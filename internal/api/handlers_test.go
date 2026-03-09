package api

import (
	"bytes"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
)

func newTestServer() *Server {
	return &Server{logger: log.New(io.Discard, "", 0)}
}

func TestHealthCheck(t *testing.T) {
	gin.SetMode(gin.TestMode)

	r := gin.New()
	s := newTestServer()
	r.GET("/health", s.healthCheck)

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("status code = %d, want %d", w.Code, http.StatusOK)
	}

	var body map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}

	if got, ok := body["status"].(string); !ok || got != "healthy" {
		t.Fatalf("status field = %#v, want %q", body["status"], "healthy")
	}
	if got, ok := body["service"].(string); !ok || got != "tasks-api" {
		t.Fatalf("service field = %#v, want %q", body["service"], "tasks-api")
	}
	if _, ok := body["timestamp"].(string); !ok {
		t.Fatalf("timestamp field missing or not string: %#v", body["timestamp"])
	}
}

func TestCreateTask_InvalidJSON(t *testing.T) {
	gin.SetMode(gin.TestMode)

	r := gin.New()
	s := newTestServer()
	r.POST("/api/v1/tasks", s.createTask)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/tasks", bytes.NewBufferString(`{"type":`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Fatalf("status code = %d, want %d", w.Code, http.StatusBadRequest)
	}
}

func TestCreateTask_MissingRequiredFields(t *testing.T) {
	gin.SetMode(gin.TestMode)

	r := gin.New()
	s := newTestServer()
	r.POST("/api/v1/tasks", s.createTask)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/tasks", bytes.NewBufferString(`{"type":"email"}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Fatalf("status code = %d, want %d", w.Code, http.StatusBadRequest)
	}
}

func TestGetTask_InvalidID(t *testing.T) {
	gin.SetMode(gin.TestMode)

	r := gin.New()
	s := newTestServer()
	r.GET("/api/v1/tasks/:id", s.getTask)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/tasks/not-a-uuid", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Fatalf("status code = %d, want %d", w.Code, http.StatusBadRequest)
	}
}
