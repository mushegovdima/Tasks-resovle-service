package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/confluentinc/confluent-kafka-go/kafka"
	"github.com/mushegovdima/TasksHighLoadService/internal/config"
)

type Producer = kafka.Producer

type SendOptions struct {
	// Retries is number of retry attempts (0 = no retries)
	Retries int
	// Timeout for the operation (if 0, uses 30s default)
	Timeout time.Duration
}

func CreateProducer(cfg config.Config, logger *log.Logger) (*Producer, error) {
	// Получаем полную конфигурацию producer'а (базовая + JSON)
	producerConfig, err := cfg.GetKafkaProducerConfig()
	if err != nil {
		logger.Printf("Failed to get Kafka producer config: %v", err)
		return nil, err
	}

	// Конвертируем в kafka.ConfigMap
	kafkaConfigMap := kafka.ConfigMap{}
	for key, value := range producerConfig {
		kafkaConfigMap[key] = value
	}

	logger.Printf("Creating Kafka producer with config keys: %v", getConfigKeys(producerConfig))

	p, err := kafka.NewProducer(&kafkaConfigMap)
	if err != nil {
		logger.Printf("Failed to create producer: %s", err)
		return nil, err
	}

	logger.Printf("Kafka producer created successfully")
	return p, nil
}

// getConfigKeys возвращает список ключей конфигурации для логирования (без значений)
func getConfigKeys(config map[string]interface{}) []string {
	keys := make([]string, 0, len(config))
	for key := range config {
		// Скрываем чувствительные данные
		if key == "sasl.password" || key == "password" {
			keys = append(keys, key+"=***")
		} else {
			keys = append(keys, key)
		}
	}
	return keys
}

func Close(p *Producer) error {
	if p != nil {
		p.Flush(30 * 1000)
		p.Close()
	}
	return nil
}

// SendMessage sends message to Kafka with guaranteed delivery confirmation and optional retries
func SendMessage(ctx context.Context, p *Producer, topic string, key string, value interface{}, opts SendOptions, logger *log.Logger) error {
	if opts.Timeout == 0 {
		opts.Timeout = 30 * time.Second
	}

	// Marshal message
	val, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("failed to marshal message: %w", err)
	}

	// If no retries, call direct
	if opts.Retries == 0 {
		return sendMessageSync(ctx, p, topic, key, val, opts.Timeout, logger)
	}

	// Handle retries
	var lastErr error
	for attempt := 0; attempt <= opts.Retries; attempt++ {
		if attempt > 0 {
			logger.Printf("Retrying message send, attempt %d/%d", attempt, opts.Retries)

			// Check if context cancelled during retry delay
			select {
			case <-time.After(time.Duration(attempt*100) * time.Millisecond):
			case <-ctx.Done():
				return fmt.Errorf("retry cancelled: %w", ctx.Err())
			}
		}

		err := sendMessageSync(ctx, p, topic, key, val, opts.Timeout, logger)
		if err == nil {
			return nil
		}
		lastErr = err
		logger.Printf("Failed to send message on attempt %d: %v", attempt+1, err)

		// Check if context cancelled before next attempt
		if ctx.Err() != nil {
			return fmt.Errorf("retry cancelled after attempt %d: %w", attempt+1, ctx.Err())
		}
	}
	return fmt.Errorf("failed to send message after %d attempts: %w", opts.Retries+1, lastErr)
}

// sendMessageSync sends message synchronously with guaranteed delivery confirmation
func sendMessageSync(ctx context.Context, p *Producer, topic string, key string, value []byte, timeout time.Duration, logger *log.Logger) error {
	deliveryChan := make(chan kafka.Event, 1)

	err := p.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: kafka.PartitionAny},
		Value:          value,
		Key:            []byte(key),
	}, deliveryChan)

	if err != nil {
		return fmt.Errorf("failed to produce message: %w", err)
	}

	select {
	case e := <-deliveryChan:
		m := e.(*kafka.Message)
		if m.TopicPartition.Error != nil {
			return fmt.Errorf("delivery failed: %w", m.TopicPartition.Error)
		}
		logger.Printf("Message delivered to topic %s [%d] at offset %v",
			*m.TopicPartition.Topic, m.TopicPartition.Partition, m.TopicPartition.Offset)
		return nil

	case <-time.After(timeout):
		// Check producer queue size on timeout
		queueSize := p.Len()
		if queueSize > 0 {
			logger.Printf("Delivery timeout: %d messages still in producer queue", queueSize)
		}
		return fmt.Errorf("message delivery timeout after %v (queue size: %d) - message may still be processed", timeout, queueSize)

	case <-ctx.Done():
		queueSize := p.Len()
		logger.Printf("Message send cancelled (queue size: %d)", queueSize)
		return fmt.Errorf("message send cancelled: %w", ctx.Err())
	}
}
