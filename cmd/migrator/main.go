package main

import (
	"context"
	"fmt"
	"log"
	"os"

	"github.com/mushegovdima/TasksHighLoadService/internal/config"
	"github.com/mushegovdima/TasksHighLoadService/internal/db"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("failed to load config: %v", err)
	}

	pg, err := db.NewPostgres(cfg.PgConnection)
	if err != nil {
		log.Fatalf("failed to connect to postgres: %v", err)
	}
	defer pg.Close()

	ctx := context.Background()

	cmd := "up"
	if len(os.Args) > 1 {
		cmd = os.Args[1]
	}

	switch cmd {
	case "up":
		cnt, err := pg.Migrate(ctx)
		if err != nil {
			log.Fatalf("migrate up: %v", err)
		}
		fmt.Printf("migrations applied. count: %d\n", cnt)

	case "rollback":
		if err := pg.Rollback(ctx); err != nil {
			log.Fatalf("migrate rollback: %v", err)
		}
		fmt.Println("last migration rolled back")

	case "status":
		if err := pg.MigrateStatus(ctx); err != nil {
			log.Fatalf("migrate status: %v", err)
		}

	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\nusage: migrator [up|rollback|status]\n", cmd)
		os.Exit(1)
	}
}
