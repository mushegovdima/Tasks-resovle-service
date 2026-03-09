package api

import (
	"database/sql"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/mushegovdima/TasksHighLoadService/internal/kafka"
	"github.com/mushegovdima/TasksHighLoadService/internal/models"
)

// CreateTaskRequest represents a request to create a task
type CreateTaskRequest struct {
	Type    string                 `json:"type" binding:"required"`
	Payload map[string]interface{} `json:"payload" binding:"required"`
}

type TaskDetailsResponse struct {
	Task   models.TaskModel    `json:"task"`
	Status []models.TaskStatus `json:"status"`
}

func (s *Server) healthCheck(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"timestamp": time.Now().UTC().Format(time.RFC3339),
		"service":   "tasks-api",
		"status":    "healthy",
	})
}

func (s *Server) createTask(c *gin.Context) {
	var req CreateTaskRequest

	if err := c.ShouldBindJSON(&req); err != nil {
		s.logger.Printf("Failed to bind request: %v", err)
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "Invalid request format",
		})
		return
	}

	// Create task
	taskID, err := uuid.NewV7()
	if err != nil {
		s.logger.Printf("Failed to generate task ID: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "Failed to generate task ID",
		})
		return
	}

	task := models.TaskModel{
		Id:        taskID,
		Type:      req.Type,
		Payload:   req.Payload,
		CreatedAt: time.Now().UTC(),
	}

	if err = s.pg.CreateTask(c.Request.Context(), task); err != nil {
		s.logger.Printf("Failed to persist task: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to persist task"})
		return
	}

	pendingStatus := models.TaskStatus{
		TaskId:    taskID,
		Status:    models.TaskStatusPending,
		Timestamp: task.CreatedAt,
		Message:   "pending",
	}
	if err = s.pg.CreateTaskStatus(c.Request.Context(), pendingStatus); err != nil {
		s.logger.Printf("Failed to persist pending status: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to persist task status"})
		return
	}

	msgOptions := kafka.SendOptions{
		Retries: 3,
		Timeout: s.cfg.ApiRequestTimeout,
	}

	partitionKey := taskID.String() // Default partition key for load balancing
	err = kafka.SendMessage(c.Request.Context(), s.producer, s.cfg.KafkaTasksTopic, partitionKey, task, msgOptions, s.logger)
	if err != nil {
		s.logger.Printf("Failed to send task to Kafka: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{
			"error":   "Failed to queue task",
			"details": err.Error(),
		})
		return
	}

	s.logger.Printf("Created task: %s (%+v)", taskID, task)
	c.JSON(http.StatusCreated, gin.H{
		"task_id": taskID.String(),
	})
}

// getTask retrieves task details
func (s *Server) getTask(c *gin.Context) {
	taskID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid task ID"})
		return
	}

	task, err := s.pg.GetTaskByID(c.Request.Context(), taskID)
	if err != nil {
		if err == sql.ErrNoRows {
			c.JSON(http.StatusNotFound, gin.H{"error": "Task not found"})
			return
		}
		s.logger.Printf("Failed to get task: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to get task"})
		return
	}

	statuses, err := s.pg.GetTaskStatuses(c.Request.Context(), taskID)
	if err != nil {
		if err == sql.ErrNoRows {
			c.JSON(http.StatusNotFound, gin.H{"error": "Task status not found"})
			return
		}
		s.logger.Printf("Failed to get task status: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to get task status"})
		return
	}

	c.JSON(http.StatusOK, TaskDetailsResponse{
		Task:   *task,
		Status: *statuses,
	})
}
