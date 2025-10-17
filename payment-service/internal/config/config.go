package config

import (
	"flag"
	"fmt"
	"os"
	"strings"
	"time"
)

type Config struct {
	Port        string
	DatabaseURL string
	Kafka       KafkaConfig
}

type KafkaConfig struct {
	Brokers         []string
	Topic           string
	TopicResponses  string
	ConsumerGroupID string
	Producer        ProducerConfig
	Outbox          OutboxConfig
}

type ProducerConfig struct {
	Timeout    time.Duration
	MaxRetries int
}

type OutboxConfig struct {
	Interval  time.Duration
	BatchSize int
}

func Load() *Config {
	cfg := &Config{}

	var kafkaBrokers string

	flag.StringVar(&cfg.Port, "PORT", getEnv("PORT", ":8081"), "HTTP Server address")
	flag.StringVar(&cfg.DatabaseURL, "DB", getEnv("DATABASE_URL", ""), "Postgres database URL")

	flag.StringVar(&cfg.Kafka.Topic, "KAFKA_TOPIC", getEnv("KAFKA_TOPIC", "orders"), "Kafka topic to consume")
	flag.StringVar(&cfg.Kafka.TopicResponses, "KAFKA_TOPIC_RESPONSES",
		getEnv("KAFKA_TOPIC_RESPONSES", "orders_responses"), "Kafka topic for responses")
	flag.StringVar(&kafkaBrokers, "KAFKA_BROKERS", os.Getenv("KAFKA_BROKERS"), "Kafka brokers, comma-separated")
	flag.StringVar(&cfg.Kafka.ConsumerGroupID, "KAFKA_CONSUMER_GROUP",
		os.Getenv("KAFKA_CONSUMER_GROUP"), "Kafka consumer group ID")

	flag.DurationVar(&cfg.Kafka.Producer.Timeout, "KAFKA_PRODUCER_TIMEOUT", 10*time.Second, "Kafka producer timeout")
	flag.IntVar(&cfg.Kafka.Producer.MaxRetries, "KAFKA_PRODUCER_RETRIES", 3, "Kafka producer max retries")

	flag.DurationVar(&cfg.Kafka.Outbox.Interval, "KAFKA_OUTBOX_INTERVAL", 5*time.Second, "Outbox dispatcher interval")
	flag.IntVar(&cfg.Kafka.Outbox.BatchSize, "KAFKA_OUTBOX_BATCH_SIZE", 100, "Outbox dispatcher batch size")

	flag.Parse()

	if kafkaBrokers != "" {
		cfg.Kafka.Brokers = strings.Split(kafkaBrokers, ",")
	}

	if cfg.DatabaseURL == "" {
		fmt.Fprintln(os.Stderr, "DATABASE_URL is required")
		os.Exit(1)
	}

	return cfg
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
