package config

import (
	"log"
	"time"

	"github.com/caarlos0/env/v10"
	"github.com/joho/godotenv"
)

// TODO: Implement config

type Config struct {
	// Api configuration
	ApiAddress        string        `env:"API_ADDRESS" envDefault:"localhost:8080"`
	ApiRequestTimeout time.Duration `env:"API_REQUEST_TIMEOUT" envDefault:"30s"`

	// Database configuration
	PgConnection string `env:"PG_CONNECTION"`

	// Kafka configuration
	KafkaBrokers             string        `env:"KAFKA_BROKERS" envDefault:"localhost:9092"`
	KafkaUsername            string        `env:"KAFKA_USERNAME"`
	KafkaPassword            string        `env:"KAFKA_PASSWORD"`
	KafkaTasksTopic          string        `env:"KAFKA_TASKS_TOPIC" envDefault:"tasks"`
	KafkaProcessedTasksTopic string        `env:"KAFKA_PROCESSED_TASKS_TOPIC" envDefault:"processed_tasks"`
	KafkaConsumerGroup       string        `env:"KAFKA_CONSUMER_GROUP" envDefault:"tasks-workers"`
	KafkaStatusConsumerGroup string        `env:"KAFKA_STATUS_CONSUMER_GROUP" envDefault:"tasks-status-writer"`
	KafkaProducerTimeout     time.Duration `env:"KAFKA_PRODUCER_TIMEOUT" envDefault:"10s"`

	// Redis configuration (idempotency)
	RedisConnection  string        `env:"REDIS_CONNECTION" envDefault:"redis://localhost:6379/0"`
	RedisTaskLockTTL time.Duration `env:"REDIS_TASK_LOCK_TTL" envDefault:"10m"`

	// Kafka Producer detailed configuration
	KafkaProducerAcks                string `env:"KAFKA_PRODUCER_ACKS" envDefault:"all"`
	KafkaProducerRetries             int    `env:"KAFKA_PRODUCER_RETRIES" envDefault:"3"`
	KafkaProducerRetryBackoffMs      int    `env:"KAFKA_PRODUCER_RETRY_BACKOFF_MS" envDefault:"100"`
	KafkaProducerCompressionType     string `env:"KAFKA_PRODUCER_COMPRESSION_TYPE" envDefault:"snappy"`
	KafkaProducerBatchSize           int    `env:"KAFKA_PRODUCER_BATCH_SIZE" envDefault:"16384"`
	KafkaProducerLingerMs            int    `env:"KAFKA_PRODUCER_LINGER_MS" envDefault:"5"`
	KafkaProducerMaxInFlightRequests int    `env:"KAFKA_PRODUCER_MAX_IN_FLIGHT_REQUESTS" envDefault:"1"`
	KafkaProducerEnableIdempotence   bool   `env:"KAFKA_PRODUCER_ENABLE_IDEMPOTENCE" envDefault:"true"`
	KafkaProducerRequestTimeoutMs    int    `env:"KAFKA_PRODUCER_REQUEST_TIMEOUT_MS" envDefault:"30000"`
	KafkaProducerDeliveryTimeoutMs   int    `env:"KAFKA_PRODUCER_DELIVERY_TIMEOUT_MS" envDefault:"120000"`

	// Kafka Consumer detailed configuration
	KafkaConsumerAutoOffsetReset     string `env:"KAFKA_CONSUMER_AUTO_OFFSET_RESET" envDefault:"earliest"`
	KafkaConsumerEnableAutoCommit    bool   `env:"KAFKA_CONSUMER_ENABLE_AUTO_COMMIT" envDefault:"false"`
	KafkaConsumerSessionTimeoutMs    int    `env:"KAFKA_CONSUMER_SESSION_TIMEOUT_MS" envDefault:"30000"`
	KafkaConsumerHeartbeatIntervalMs int    `env:"KAFKA_CONSUMER_HEARTBEAT_INTERVAL_MS" envDefault:"10000"`
	KafkaConsumerFetchMinBytes       int    `env:"KAFKA_CONSUMER_FETCH_MIN_BYTES" envDefault:"1024"`

	// Worker Configuration
	WorkerPoolSize          int           `env:"WORKER_POOL_SIZE" envDefault:"10"`
	WorkerProcessingTimeout time.Duration `env:"WORKER_PROCESSING_TIMEOUT" envDefault:"30s"`

	// Logging
	LogLevel string `env:"LOG_LEVEL" envDefault:"info"`
}

func Load() (*Config, error) {
	// Try to load debug.env if it exists
	_ = godotenv.Load("debug.env")
	// Also try to load .env for production
	_ = godotenv.Load(".env")

	cfg := Config{}
	if err := env.Parse(&cfg); err != nil {
		log.Fatalf("Failed to parse config: %v", err)
		return nil, err
	}

	return &cfg, nil
}

// GetKafkaProducerConfig returns complete Producer configuration as map
func (c *Config) GetKafkaProducerConfig() (map[string]interface{}, error) {
	// Конфигурация из отдельных переменных окружения
	config := map[string]interface{}{
		"bootstrap.servers":                     c.KafkaBrokers,
		"acks":                                  c.KafkaProducerAcks,
		"retries":                               c.KafkaProducerRetries,
		"retry.backoff.ms":                      c.KafkaProducerRetryBackoffMs,
		"compression.type":                      c.KafkaProducerCompressionType,
		"batch.size":                            c.KafkaProducerBatchSize,
		"linger.ms":                             c.KafkaProducerLingerMs,
		"max.in.flight.requests.per.connection": c.KafkaProducerMaxInFlightRequests,
		"enable.idempotence":                    c.KafkaProducerEnableIdempotence,
		"request.timeout.ms":                    c.KafkaProducerRequestTimeoutMs,
		"delivery.timeout.ms":                   c.KafkaProducerDeliveryTimeoutMs,
		"message.timeout.ms":                    int(c.KafkaProducerTimeout.Milliseconds()),
	}

	// Добавляем аутентификацию если есть
	if c.KafkaUsername != "" && c.KafkaPassword != "" {
		config["security.protocol"] = "SASL_PLAINTEXT"
		config["sasl.mechanism"] = "PLAIN"
		config["sasl.username"] = c.KafkaUsername
		config["sasl.password"] = c.KafkaPassword
	}

	return config, nil
}

// GetKafkaConsumerConfig returns complete Consumer configuration as map
func (c *Config) GetKafkaConsumerConfig() (map[string]interface{}, error) {
	// Configuration from individual environment variables
	config := map[string]interface{}{
		"bootstrap.servers":     c.KafkaBrokers,
		"group.id":              c.KafkaConsumerGroup,
		"auto.offset.reset":     c.KafkaConsumerAutoOffsetReset,
		"enable.auto.commit":    c.KafkaConsumerEnableAutoCommit,
		"session.timeout.ms":    c.KafkaConsumerSessionTimeoutMs,
		"heartbeat.interval.ms": c.KafkaConsumerHeartbeatIntervalMs,
		"fetch.min.bytes":       c.KafkaConsumerFetchMinBytes,
	}

	// Add authentication if provided
	if c.KafkaUsername != "" && c.KafkaPassword != "" {
		config["security.protocol"] = "SASL_PLAINTEXT"
		config["sasl.mechanism"] = "PLAIN"
		config["sasl.username"] = c.KafkaUsername
		config["sasl.password"] = c.KafkaPassword
	}

	return config, nil
}
