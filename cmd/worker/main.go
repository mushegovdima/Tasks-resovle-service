package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"runtime/debug"
	"sync"
	"syscall"
	"time"

	"github.com/confluentinc/confluent-kafka-go/kafka"
	"github.com/mushegovdima/TasksHighLoadService/internal/config"
	"github.com/mushegovdima/TasksHighLoadService/internal/db"
	kafkaClient "github.com/mushegovdima/TasksHighLoadService/internal/kafka"
	"github.com/mushegovdima/TasksHighLoadService/internal/models"
	"github.com/mushegovdima/TasksHighLoadService/internal/redis"
	"github.com/mushegovdima/TasksHighLoadService/internal/worker"
	goredis "github.com/redis/go-redis/v9"
)

// TaskWithMessage - task with Kafka metadata (defined here, not in pool)
type TaskWithMessage struct {
	Task     models.TaskModel
	Message  *kafka.Message
	Consumer *kafka.Consumer
}

func main() {
	// Load configuration
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	// Initialize logger
	logger := log.New(os.Stdout, "[WORKER] ", log.LstdFlags|log.Lshortfile)

	// Initialize Redis client for idempotency
	redisClient, err := redis.New(cfg.RedisConnection)
	if err != nil {
		logger.Printf("Failed to initialize Redis client: %v", err)
		return
	}
	defer redisClient.Close()

	// Initialize Postgres client
	pg, err := db.NewPostgres(cfg.PgConnection)
	if err != nil {
		logger.Printf("Failed to initialize Postgres client: %v", err)
		return
	}
	defer pg.Close()

	// Initialize Kafka consumer
	consumer, err := kafkaClient.CreateConsumer(*cfg, logger)
	if err != nil {
		logger.Fatalf("Failed to create Kafka consumer: %v", err)
	}
	defer consumer.Close()

	// Subscribe to tasks topic
	if err := consumer.Subscribe(cfg.KafkaTasksTopic, nil); err != nil {
		logger.Fatalf("Failed to subscribe to topic: %v", err)
	}

	// Dynamic scaling parameters
	minWorkers := 1                  // Minimum count
	maxWorkers := cfg.WorkerPoolSize // Maximum from config

	// Create task handler function (business logic stays here!)
	taskHandler := func(taskWithMsg TaskWithMessage) {
		ctx := context.Background()

		alreadyProcessed, checkErr := IsTaskProcessed(redisClient, ctx, taskWithMsg.Task.Id.String())
		if checkErr != nil {
			logger.Printf("Failed to check idempotency for task %s: %v", taskWithMsg.Task.Id, checkErr)
			return
		}

		if alreadyProcessed {
			logger.Printf("Task %s already processed, skipping duplicate", taskWithMsg.Task.Id)
			if _, commitErr := taskWithMsg.Consumer.CommitMessage(taskWithMsg.Message); commitErr != nil {
				logger.Printf("Failed to commit duplicate message for task %s: %v", taskWithMsg.Task.Id, commitErr)
			}
			return
		}

		// Write "in_progress" status before processing
		inProgress := models.TaskStatus{TaskId: taskWithMsg.Task.Id, Status: models.TaskStatusInProgress, Timestamp: time.Now().UTC(), Message: "in_progress"}
		if statusErr := pg.CreateTaskStatus(ctx, inProgress); statusErr != nil {
			logger.Printf("Failed to write in_progress status for task %s: %v", taskWithMsg.Task.Id, statusErr)
		}

		processErr := processTask(taskWithMsg, logger)

		// Write final status after processing
		finalStatus := models.TaskStatus{TaskId: taskWithMsg.Task.Id, Status: models.TaskStatusCompleted, Timestamp: time.Now().UTC(), Message: "completed"}
		if processErr != nil {
			finalStatus.Status = models.TaskStatusFailed
			finalStatus.Message = processErr.Error()
		}
		if statusErr := pg.CreateTaskStatus(ctx, finalStatus); statusErr != nil {
			logger.Printf("Failed to write final status for task %s: %v", taskWithMsg.Task.Id, statusErr)
		}

		if processErr == nil {
			marked, markErr := SetTaskAsProcessed(redisClient, ctx, taskWithMsg.Task.Id.String(), cfg.RedisTaskLockTTL)
			if markErr != nil {
				logger.Printf("Failed to set processed marker for task %s: %v", taskWithMsg.Task.Id, markErr)
				return
			}
			if !marked {
				logger.Printf("Task %s processed marker already exists, skipping commit as duplicate", taskWithMsg.Task.Id)
				if _, commitErr := taskWithMsg.Consumer.CommitMessage(taskWithMsg.Message); commitErr != nil {
					logger.Printf("Failed to commit duplicate message for task %s: %v", taskWithMsg.Task.Id, commitErr)
				}
				return
			}

			if _, err := taskWithMsg.Consumer.CommitMessage(taskWithMsg.Message); err != nil {
				logger.Printf("Failed to commit message for task %s: %v", taskWithMsg.Task.Id, err)
			} else {
				logger.Printf("Successfully processed and committed task %s", taskWithMsg.Task.Id)
			}
			return
		}

		logger.Printf("Task %s failed: %v", taskWithMsg.Task.Id, processErr)
	}

	// Create Generic pool with TaskWithMessage type
	pool := worker.NewPool(minWorkers, maxWorkers, 15*time.Second, taskHandler, logger)
	pool.Start()

	// Graceful shutdown channel
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var wg sync.WaitGroup
	wg.Add(1)

	// Start consumer in separate goroutine
	go func() {
		defer wg.Done()

		for {
			msg, err := consumer.ReadMessage(1000)
			if err != nil {
				var kafkaErr kafka.Error
				if errors.As(err, &kafkaErr) && kafkaErr.Code() == kafka.ErrTimedOut {
					if ctx.Err() != nil {
						logger.Println("Received shutdown signal, stopping consumer...")
						return
					}
					continue
				}

				if ctx.Err() != nil {
					logger.Println("Received shutdown signal, stopping consumer...")
					return
				}
				logger.Printf("Consumer error: %v", err)
				continue
			}

			var task models.TaskModel
			if err := json.Unmarshal(msg.Value, &task); err != nil {
				logger.Printf("Failed to unmarshal task: %v", err)
				consumer.CommitMessage(msg)
				continue
			}

			// Submit task to pool
			pool.Submit(TaskWithMessage{
				Task:     task,
				Message:  msg,
				Consumer: consumer,
			})
		}
	}()

	logger.Printf("Worker service started, waiting for tasks...")

	// Wait for shutdown signal
	<-ctx.Done()
	logger.Println("Shutting down worker service...")

	// Stop worker pool
	wg.Wait()
	pool.Stop()
}

// processTask - business logic for specific task types (all logic here!)
func processTask(taskWithMsg TaskWithMessage, logger *log.Logger) (err error) {
	defer func() {
		if r := recover(); r != nil {
			logger.Printf("Panic while processing task %s: %v\n%s", taskWithMsg.Task.Id, r, debug.Stack())
			err = fmt.Errorf("panic during task processing: %v", r)
		}
	}()

	task := taskWithMsg.Task
	logger.Printf("Processing task %s (type: %s)", task.Id, task.Type)

	switch task.Type {
	case "email":
		time.Sleep(50 * time.Second) // Simulate email processing
		logger.Printf("Email sent for task %s", task.Id)
	case "data_processing":
		time.Sleep(2500 * time.Millisecond) // Simulate data processing
		logger.Printf("Data processed for task %s", task.Id)
	default:
		panic(fmt.Sprintf("Unknown task type: %s", task.Type))
	}
	return nil
}

// Get Redis key for task processing guard
func TaskProcessingKey(taskId string) string {
	return fmt.Sprintf("task_guard:%s", taskId)
}

// SetTaskAsProcessed tries to set a Redis key for the task with NX option and TTL. Returns true if the key was set (task is now marked as processed), false if the key already exists (task was already processed).
func SetTaskAsProcessed(c *redis.RedisClient, ctx context.Context, taskId string, ttl time.Duration) (bool, error) {
	key := TaskProcessingKey(taskId)
	res, err := c.Raw().SetArgs(ctx, key, "processed", goredis.SetArgs{Mode: "NX", TTL: ttl}).Result()
	if err == goredis.Nil {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("failed to acquire lock for task %s: %w", taskId, err)
	}
	return res == "OK", nil
}

// IsTaskProcessed checks whether successful processing marker already exists.
func IsTaskProcessed(c *redis.RedisClient, ctx context.Context, taskId string) (bool, error) {
	key := TaskProcessingKey(taskId)
	exists, err := c.Raw().Exists(ctx, key).Result()
	if err != nil {
		return false, err
	}
	return exists > 0, nil
}
