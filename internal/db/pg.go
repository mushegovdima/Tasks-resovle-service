package db

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/mushegovdima/TasksHighLoadService/internal/db/migrations"
	"github.com/mushegovdima/TasksHighLoadService/internal/models"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/pgdialect"
	"github.com/uptrace/bun/driver/pgdriver"
	"github.com/uptrace/bun/migrate"
)

type Postgres struct {
	sql *sql.DB
	db  *bun.DB
}

type taskRow struct {
	bun.BaseModel `bun:"table:tasks"`

	ID        uuid.UUID              `bun:"id,pk,type:uuid"`
	Type      string                 `bun:"type,notnull"`
	Payload   map[string]interface{} `bun:"payload,type:jsonb,notnull"`
	CreatedAt time.Time              `bun:"created_at,notnull"`
}

type taskStatusRow struct {
	bun.BaseModel `bun:"table:task_status"`

	ID        int64                 `bun:"id,pk,autoincrement"`
	TaskID    uuid.UUID             `bun:"task_id,notnull,type:uuid"`
	Status    models.TaskStatusCode `bun:"status,notnull"`
	Timestamp time.Time             `bun:"timestamp,notnull"`
	Message   string                `bun:"message,notnull"`
}

func NewPostgres(connString string) (*Postgres, error) {
	sqlDB := sql.OpenDB(pgdriver.NewConnector(pgdriver.WithDSN(connString)))
	db := bun.NewDB(sqlDB, pgdialect.New())

	err := db.Ping()
	if err != nil {
		_ = sqlDB.Close()
		return nil, err
	}

	return &Postgres{sql: sqlDB, db: db}, nil
}

func (p *Postgres) Close() error {
	return p.sql.Close()
}

func (p *Postgres) DB() *bun.DB {
	return p.db
}

func (p *Postgres) CreateTask(ctx context.Context, task models.TaskModel) error {
	row := &taskRow{
		ID:        task.Id,
		Type:      task.Type,
		Payload:   task.Payload,
		CreatedAt: task.CreatedAt,
	}

	_, err := p.db.NewInsert().Model(row).Exec(ctx)
	return err
}

func (p *Postgres) CreateTaskStatus(ctx context.Context, status models.TaskStatus) error {
	row := &taskStatusRow{
		TaskID:    status.TaskId,
		Status:    status.Status,
		Timestamp: status.Timestamp,
		Message:   status.Message,
	}

	_, err := p.db.NewInsert().Model(row).Exec(ctx)
	return err
}

func (p *Postgres) GetTaskByID(ctx context.Context, taskID uuid.UUID) (*models.TaskModel, error) {
	row := &taskRow{}
	err := p.db.NewSelect().Model(row).Where("id = ?", taskID).Scan(ctx)
	if err != nil {
		return nil, err
	}

	return &models.TaskModel{
		Id:        row.ID,
		Type:      row.Type,
		Payload:   row.Payload,
		CreatedAt: row.CreatedAt,
	}, nil
}

func (p *Postgres) GetTaskStatuses(ctx context.Context, taskID uuid.UUID) (*[]models.TaskStatus, error) {
	rows := []taskStatusRow{}
	err := p.db.NewSelect().Model(&rows).
		Where("task_id = ?", taskID).
		Order("timestamp ASC").
		Scan(ctx)
	if err != nil {
		return nil, err
	}

	statuses := make([]models.TaskStatus, len(rows))
	for i, row := range rows {
		statuses[i] = models.TaskStatus{
			TaskId:    row.TaskID,
			Status:    row.Status,
			Timestamp: row.Timestamp,
			Message:   row.Message,
		}
	}
	return &statuses, nil
}

func (p *Postgres) newMigrator() (*migrate.Migrator, error) {
	m := migrate.NewMigrator(p.db, migrations.Migrations)
	return m, m.Init(context.Background())
}

func (p *Postgres) Migrate(ctx context.Context) (int, error) {
	migrator, err := p.newMigrator()
	if err != nil {
		return 0, err
	}
	group, err := migrator.Migrate(ctx)
	return len(group.Migrations.Applied()), err
}

func (p *Postgres) Rollback(ctx context.Context) error {
	migrator, err := p.newMigrator()
	if err != nil {
		return err
	}
	_, err = migrator.Rollback(ctx)
	return err
}

func (p *Postgres) MigrateStatus(ctx context.Context) error {
	migrator, err := p.newMigrator()
	if err != nil {
		return err
	}
	ms, err := migrator.MigrationsWithStatus(ctx)
	if err != nil {
		return err
	}
	for _, m := range ms {
		state := "pending"
		if !m.MigratedAt.IsZero() {
			state = "applied " + m.MigratedAt.Format(time.RFC3339)
		}
		fmt.Printf("%-40s %s\n", m.Name, state)
	}
	return nil
}
