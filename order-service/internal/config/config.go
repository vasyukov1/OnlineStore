package config

import (
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"
)

type Config struct {
	Port              string
	DatabaseURL       string
	PaymentServiceURL string
	Kafka             KafkaConfig
}

type KafkaConfig struct {
	Brokers         []string
	Topic           string
	TopicResponses  string
	ConsumerGroupID string
	Producer        ProducerConfig
	Consumer        ConsumerConfig
	Outbox          OutboxConfig
}

type ProducerConfig struct {
	Brokers     []string
	Topic       string
	Timeout     time.Duration
	MaxRetries  int
	Idempotent  bool
	Compression string
	Logger      *slog.Logger
}

type ConsumerConfig struct {
	Brokers        []string
	Topic          string
	GroupID        string
	GroupTopics    []string
	Timeout        time.Duration
	MinBytes       int
	MaxBytes       int
	MaxWait        time.Duration
	StartOffset    int64
	CommitInterval time.Duration
	Logger         *slog.Logger
}

type OutboxConfig struct {
	Interval  time.Duration
	BatchSize int
}

func Load() *Config {
	cfg := &Config{}

	var kafkaBrokers string

	// Service configuration
	flag.StringVar(&cfg.Port, "PORT", getEnv("PORT", ":8080"), "HTTP Server address")
	flag.StringVar(&cfg.DatabaseURL, "DB", getEnv("DATABASE_URL", ""), "Postgres database URL")
	flag.StringVar(&cfg.PaymentServiceURL, "PAYMENT_URL", getEnv("PAYMENT_URL", ""), "Payment Service base URL")

	// Kafka configuration
	flag.StringVar(&cfg.Kafka.Topic, "KAFKA_TOPIC", getEnv("KAFKA_TOPIC", "orders"), "Kafka topic name")
	flag.StringVar(&cfg.Kafka.TopicResponses, "KAFKA_TOPIC_RESPONSES", getEnv("KAFKA_TOPIC_RESPONSES", "orders_responses"), "Kafka responses topic name")
	flag.StringVar(&kafkaBrokers, "KAFKA_BROKERS", os.Getenv("KAFKA_BROKERS"), "Kafka brokers, comma-separated")
	flag.StringVar(&cfg.Kafka.ConsumerGroupID, "KAFKA_CONSUMER_GROUP", os.Getenv("KAFKA_CONSUMER_GROUP"), "Kafka consumer group ID")

	// Producer configuration
	flag.DurationVar(&cfg.Kafka.Producer.Timeout, "KAFKA_PRODUCER_TIMEOUT", 10*time.Second, "Kafka producer timeout")
	flag.IntVar(&cfg.Kafka.Producer.MaxRetries, "KAFKA_PRODUCER_RETRIES", 3, "Kafka producer max retries")
	flag.BoolVar(&cfg.Kafka.Producer.Idempotent, "KAFKA_PRODUCER_IDEMPOTENT", true, "Kafka producer idempotent mode")
	flag.StringVar(&cfg.Kafka.Producer.Compression, "KAFKA_PRODUCER_COMPRESSION", "snappy", "Kafka producer compression")

	// Consumer configuration
	flag.IntVar(&cfg.Kafka.Consumer.MinBytes, "KAFKA_CONSUMER_MIN_BYTES", 10e3, "Min bytes per fetch")
	flag.IntVar(&cfg.Kafka.Consumer.MaxBytes, "KAFKA_CONSUMER_MAX_BYTES", 10e6, "Max bytes per fetch")
	flag.DurationVar(&cfg.Kafka.Consumer.MaxWait, "KAFKA_CONSUMER_MAX_WAIT", 1*time.Second, "Max wait time")
	flag.DurationVar(&cfg.Kafka.Consumer.Timeout, "KAFKA_CONSUMER_TIMEOUT", 30*time.Second, "Consumer timeout")

	// Outbox configuration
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
