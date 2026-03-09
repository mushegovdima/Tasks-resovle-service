package kafka

import (
	"log"

	"github.com/confluentinc/confluent-kafka-go/kafka"
	"github.com/mushegovdima/TasksHighLoadService/internal/config"
)

type Consumer = kafka.Consumer

func CreateConsumer(cfg config.Config, logger *log.Logger) (*Consumer, error) {
	config := &kafka.ConfigMap{}
	value, err := cfg.GetKafkaConsumerConfig()
	if err != nil {
		logger.Printf("Failed to get Kafka consumer config: %v", err)
		return nil, err
	}
	for key, val := range value {
		config.SetKey(key, val)
	}

	config.SetKey("auto.commit.enable", false) // Turn off auto-commit for better control

	c, err := kafka.NewConsumer(config)
	if err != nil {
		logger.Printf("Failed to create consumer: %s", err)
		return nil, err
	}
	return c, nil
}
