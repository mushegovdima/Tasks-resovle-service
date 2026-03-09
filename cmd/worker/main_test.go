package main

import (
	"io"
	"log"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/mushegovdima/TasksHighLoadService/internal/models"
)

func TestTaskProcessingKey(t *testing.T) {
	id := "abc-123"
	want := "task_guard:abc-123"
	if got := TaskProcessingKey(id); got != want {
		t.Fatalf("TaskProcessingKey() = %q, want %q", got, want)
	}
}

func TestProcessTask_RecoversPanicForUnknownType(t *testing.T) {
	logger := log.New(io.Discard, "", 0)
	task := TaskWithMessage{
		Task: models.TaskModel{
			Id:   uuid.New(),
			Type: "unknown_type",
		},
	}

	err := processTask(task, logger)
	if err == nil {
		t.Fatal("expected non-nil error for unknown task type panic")
	}
	if !strings.Contains(err.Error(), "panic during task processing") {
		t.Fatalf("unexpected error: %v", err)
	}
}
