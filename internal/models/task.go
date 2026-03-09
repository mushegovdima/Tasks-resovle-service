package models

import (
	"time"

	"github.com/google/uuid"
)

// Task model
type TaskModel struct {
	Id        uuid.UUID              `json:"id"`         // Unique identifier
	Type      string                 `json:"type"`       // Type of task (e.g., "email", "report_generation")
	Payload   map[string]interface{} `json:"payload"`    // Arbitrary payload for the task
	CreatedAt time.Time              `json:"created_at"` // Timestamp of task creation
}

// TaskState represents the state of a task
type TaskState struct {
	TaskId  uuid.UUID              `json:"task_id"` // Unique identifier of the task
	Type    string                 `json:"type"`    // Type of task
	Payload map[string]interface{} `json:"payload"` // Arbitrary payload for the task
}

// TaskStatusCode is an enum-like status code for task lifecycle.
type TaskStatusCode uint16

const (
	TaskStatusPending TaskStatusCode = iota
	TaskStatusInProgress
	TaskStatusCompleted
	TaskStatusFailed
)

func (s TaskStatusCode) String() string {
	switch s {
	case TaskStatusPending:
		return "pending"
	case TaskStatusInProgress:
		return "in_progress"
	case TaskStatusCompleted:
		return "completed"
	case TaskStatusFailed:
		return "failed"
	default:
		return "unknown"
	}
}

// TaskStatus represents the status of a task
type TaskStatus struct {
	TaskId    uuid.UUID      `json:"task_id"`   // Unique identifier of the task
	Status    TaskStatusCode `json:"status"`    // Task status enum
	Timestamp time.Time      `json:"timestamp"` // Timestamp of the status update
	Message   string         `json:"message"`   // Optional message for additional info (e.g., error details)
}
