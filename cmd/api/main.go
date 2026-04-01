package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/mushegovdima/TasksHighLoadService/internal/api"
	"github.com/mushegovdima/TasksHighLoadService/internal/config"
	"github.com/mushegovdima/TasksHighLoadService/internal/db"
	"github.com/mushegovdima/TasksHighLoadService/internal/kafka"
)

func main() {
	// Load configuration
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	// Initialize logger
	logger := log.New(os.Stdout, "api: ", log.LstdFlags)

	// Initialize Kafka producer to send tasks to workers
	producer, err := kafka.CreateProducer(*cfg, logger)
	if err != nil {
		logger.Fatalf("Failed to create Kafka producer: %v", err)
	}
	defer producer.Close()

	pg, err := db.NewPostgres(cfg.PgConnection)
	if err != nil {
		logger.Fatalf("Failed to initialize Postgres client: %v", err)
	}
	defer pg.Close()

	if _, err := pg.Migrate(context.Background()); err != nil {
		logger.Fatalf("Failed to run migrations: %v", err)
	}

	// Create and start API server
	server := api.NewServer(cfg, producer, pg, logger)

	// Start server in goroutine
	go func() {
		if err := server.Start(); err != nil {
			logger.Fatalf("Failed to start server: %v", err)
		}
	}()

	// Wait for shutdown signal
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	<-sigChan

	logger.Println("Shutting down server...")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := server.Stop(ctx); err != nil {
		logger.Fatalf("Failed to shutdown server: %v", err)
	}

	logger.Println("Server gracefully stopped")
}
