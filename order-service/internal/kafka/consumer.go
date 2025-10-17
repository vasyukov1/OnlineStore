package kafka

import (
	"context"
	"errors"
	"fmt"
	"github.com/segmentio/kafka-go"
	"log"
	"log/slog"
	"order-service/internal/config"
	"order-service/internal/domain"
	"order-service/internal/repository"
	"time"
)

type Consumer struct {
	reader    *kafka.Reader
	inboxRepo *repository.InboxRepo
	handler   func(domain.InboxMessage) error
	config    config.ConsumerConfig
	logger    *slog.Logger
}

func NewConsumer(cfg config.ConsumerConfig, inboxRepo *repository.InboxRepo, handler func(domain.InboxMessage) error) (*Consumer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, fmt.Errorf("kafka brokers are required")
	}
	if cfg.Topic == "" && len(cfg.GroupTopics) == 0 {
		return nil, fmt.Errorf("kafka topic or group topics are required")
	}
	if cfg.GroupID == "" {
		return nil, fmt.Errorf("kafka group ID is required")
	}

	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	// Settings of reader
	readerConfig := kafka.ReaderConfig{
		Brokers:        cfg.Brokers,
		GroupID:        cfg.GroupID,
		MinBytes:       cfg.MinBytes,
		MaxBytes:       cfg.MaxBytes,
		MaxWait:        cfg.MaxWait,
		CommitInterval: cfg.CommitInterval,
		StartOffset:    kafka.FirstOffset,
	}

	if cfg.Topic != "" {
		readerConfig.Topic = cfg.Topic
	} else {
		readerConfig.GroupTopics = cfg.GroupTopics
	}

	reader := kafka.NewReader(readerConfig)

	cfg.Logger.Info("Kafka consumer initialized",
		"brokers", cfg.Brokers,
		"topic", cfg.Topic,
		"group_topics", cfg.GroupTopics,
		"group_id", cfg.GroupID,
		"start_offset", readerConfig.StartOffset)

	return &Consumer{
		reader:    reader,
		inboxRepo: inboxRepo,
		handler:   handler,
		config:    cfg,
		logger:    cfg.Logger,
	}, nil
}

func (c *Consumer) Start(ctx context.Context) {
	c.logger.Info("Starting Kafka consumer")

	for {
		select {
		case <-ctx.Done():
			c.logger.Info("Kafka consumer stopped by context")
			return
		default:
			if err := c.processMessage(ctx); err != nil {
				if errors.Is(err, context.Canceled) {
					return
				}
				c.logger.Error("Failed to process message", "error", err)
				time.Sleep(1 * time.Second)
			}
		}
	}
}

func (c *Consumer) processMessage(ctx context.Context) error {
	// Read message with timeout
	msgCtx, cancel := context.WithTimeout(ctx, c.config.Timeout)
	defer cancel()

	msg, err := c.reader.FetchMessage(msgCtx)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return nil
		}
		return fmt.Errorf("failed to fetch message: %w", err)
	}

	c.logger.Debug("Message received",
		"topic", msg.Topic,
		"partition", msg.Partition,
		"offset", msg.Offset,
		"key", string(msg.Key),
		"size", len(msg.Value))

	// Create Inbox message
	inboxMsg := domain.InboxMessage{
		ID:         generateMessageID(msg),
		ReceivedAt: time.Now().UTC(),
		EventType:  extractEventType(msg),
		Payload:    msg.Value,
		Source:     msg.Topic,
		Partition:  msg.Partition,
		Offset:     msg.Offset,
	}

	// Save in Inbox with check of double
	saved, err := c.inboxRepo.SaveIfNotExists(ctx, &inboxMsg)
	if err != nil {
		return fmt.Errorf("failed to save inbox message: %w", err)
	}

	if !saved {
		log.Printf("Message already processed: %s", inboxMsg.ID)
		return c.reader.CommitMessages(ctx, msg)
	}

	// Processing message
	if err := c.handleMessageWithRetry(ctx, inboxMsg); err != nil {
		c.logger.Error("Failed to process message after retries",
			"message_id", inboxMsg.ID,
			"error", err)
		return err
	}

	// Mark as processed
	if err := c.inboxRepo.MarkProcessed(ctx, inboxMsg.ID); err != nil {
		c.logger.Error("Failed to mark message as processed",
			"message_id", inboxMsg.ID,
			"error", err)
		return fmt.Errorf("failed to mark message as processed: %w", err)
	}

	// Commit offset
	if err := c.reader.CommitMessages(ctx, msg); err != nil {
		return fmt.Errorf("failed to commit message: %w", err)
	}

	c.logger.Debug("Message processed successfully",
		"message_id", inboxMsg.ID,
		"offset", msg.Offset)

	return nil
}

func (c *Consumer) handleMessageWithRetry(ctx context.Context, msg domain.InboxMessage) error {
	const maxRetries = 3
	var lastErr error

	for attempt := 1; attempt <= maxRetries; attempt++ {
		if err := c.handler(msg); err != nil {
			lastErr = err
			c.logger.Warn("Handler failed, retrying",
				"attempt", attempt,
				"max_retries", maxRetries,
				"error", err)

			if attempt < maxRetries {
				select {
				case <-time.After(time.Duration(attempt) * time.Second):
					continue
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		} else {
			return nil
		}
	}

	return fmt.Errorf("handler failed after %d attempts: %w", maxRetries, lastErr)
}

func (c *Consumer) Close() error {
	c.logger.Info("Closing Kafka consumer")
	err := c.reader.Close()
	if err != nil {
		c.logger.Error("Failed to close Kafka consumer", "error", err)
		return fmt.Errorf("failed to close consumer: %w", err)
	}
	c.logger.Info("Kafka consumer closed successfully")
	return nil
}

// HealthCheck for Kafka
func (c *Consumer) HealthCheck(ctx context.Context) error {
	_, err := c.reader.FetchMessage(ctx)
	if err != nil && !errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("kafka consumer health check failed: %w", err)
	}
	return nil
}

// Supportive functions
func generateMessageID(msg kafka.Message) string {
	return fmt.Sprintf("%s-%d-%d", msg.Topic, msg.Partition, msg.Offset)
}

func extractEventType(msg kafka.Message) string {
	for _, header := range msg.Headers {
		if header.Key == "event-type" {
			return string(header.Value)
		}
	}
	return msg.Topic
}
