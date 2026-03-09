package api

import (
	"context"
	"log"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/mushegovdima/TasksHighLoadService/internal/config"
	"github.com/mushegovdima/TasksHighLoadService/internal/db"
	"github.com/mushegovdima/TasksHighLoadService/internal/kafka"
)

type Server struct {
	httpServer *http.Server
	router     *gin.Engine
	producer   *kafka.Producer
	pg         *db.Postgres
	logger     *log.Logger
	cfg        *config.Config
}

func NewServer(cfg *config.Config, producer *kafka.Producer, pg *db.Postgres, logger *log.Logger) *Server {
	router := gin.New()

	server := &Server{
		router:   router,
		producer: producer,
		pg:       pg,
		logger:   logger,
		cfg:      cfg,
	}

	server.setupRoutes()

	server.httpServer = &http.Server{
		Addr:    cfg.ApiAddress,
		Handler: router,
	}

	return server
}

func (s *Server) Start() error {
	s.logger.Printf("Starting server on %s", s.cfg.ApiAddress)
	return s.httpServer.ListenAndServe()
}

func (s *Server) Stop(ctx context.Context) error {
	s.logger.Println("Shutting down server...")
	return s.httpServer.Shutdown(ctx)
}

func (s *Server) setupRoutes() {
	// Health check endpoint
	s.router.GET("/health", s.healthCheck)

	// API routes
	api := s.router.Group("/api/v1")
	{
		api.POST("/tasks", s.createTask)
		api.GET("/tasks/:id", s.getTask)
	}
}
