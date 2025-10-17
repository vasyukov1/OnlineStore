package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/segmentio/kafka-go"
	"log/slog"
	"order-service/internal/config"
	"order-service/internal/domain"
	"time"
)

type Producer struct {
	writer *kafka.Writer
	topic  string
	logger *slog.Logger
}

func NewProducer(cfg config.ProducerConfig) (*Producer, error) {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	if len(cfg.Brokers) == 0 {
		return nil, fmt.Errorf("kafka brokers are required")
	}
	if cfg.Topic == "" {
		return nil, fmt.Errorf("kafka topic is required")
	}

	// Settings of writer
	writer := &kafka.Writer{
		Addr:         kafka.TCP(cfg.Brokers...),
		Topic:        cfg.Topic,
		Balancer:     &kafka.LeastBytes{},
		MaxAttempts:  cfg.MaxRetries,
		WriteTimeout: cfg.Timeout,
		RequiredAcks: kafka.RequireAll,
		Async:        false,
	}

	// Testing connection
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Check connection to Kafka
	conn, err := kafka.DialContext(ctx, "tcp", cfg.Brokers[0])
	if err != nil {
		return nil, fmt.Errorf("failed to connect to kafka: %w", err)
	}
	defer conn.Close()

	return &Producer{
		writer: writer,
		topic:  cfg.Topic,
		logger: logger,
	}, nil
}

func (p *Producer) SendOrderCreated(ctx context.Context, event domain.OrderCreatedEvent) error {
	value, err := json.Marshal(event)
	if err != nil {
		return err
	}
	msg := kafka.Message{
		Value: value,
	}
	return p.writer.WriteMessages(ctx, msg)
}

func (p *Producer) SendRaw(ctx context.Context, key, payload []byte) error {
	msg := kafka.Message{
		Key:   key,
		Value: payload,
		Time:  time.Now(),
	}

	err := p.writer.WriteMessages(ctx, msg)
	if err != nil {
		p.logger.Error("Failed to send raw message",
			"key", string(key),
			"payload_size", len(payload),
			"error", err)
		return fmt.Errorf("failed to send raw message: %w", err)
	}

	p.logger.Debug("Raw message sent successfully",
		"key", string(key),
		"payload_size", len(payload),
		"topic", p.topic)
	return nil
}

func (p *Producer) SendWithHeaders(ctx context.Context, key, payload []byte, headers map[string]string) error {
	kafkaHeaders := make([]kafka.Header, 0, len(headers))
	for k, v := range headers {
		kafkaHeaders = append(kafkaHeaders, kafka.Header{
			Key:   k,
			Value: []byte(v),
		})
	}

	msg := kafka.Message{
		Key:     key,
		Value:   payload,
		Headers: kafkaHeaders,
		Time:    time.Now(),
	}

	err := p.writer.WriteMessages(ctx, msg)
	if err != nil {
		p.logger.Error("Failed to send message with headers",
			"key", string(key),
			"headers", headers,
			"error", err)
		return fmt.Errorf("failed to send message with headers: %w", err)
	}

	return nil
}

func (p *Producer) HealthCheck(ctx context.Context) error {
	testMsg := kafka.Message{
		Key:   []byte("healthcheck"),
		Value: []byte("healthcheck"),
	}

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	err := p.writer.WriteMessages(ctx, testMsg)
	if err != nil {
		return fmt.Errorf("kafka health check failed: %w", err)
	}

	return nil
}

func (p *Producer) Close() error {
	p.logger.Info("Closing Kafka producer")
	err := p.writer.Close()
	if err != nil {
		p.logger.Error("Failed to close Kafka producer", "error", err)
		return fmt.Errorf("failed to close producer: %w", err)
	}
	p.logger.Info("Kafka producer closed successfully")
	return nil
}
