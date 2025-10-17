package kafka

import (
	"context"
	"errors"
	"fmt"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"log/slog"
	"order-service/internal/domain"
	"time"

	"order-service/internal/repository"
)

type OutboxDispatcher struct {
	repo      *repository.OutboxRepo
	producer  *Producer
	interval  time.Duration
	batchSize int
	logger    *slog.Logger
}

type OutboxDispatcherConfig struct {
	Repo      *repository.OutboxRepo
	Producer  *Producer
	Interval  time.Duration
	BatchSize int
	Logger    *slog.Logger
}

func NewOutboxDispatcher(cfg OutboxDispatcherConfig) *OutboxDispatcher {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	return &OutboxDispatcher{
		repo:      cfg.Repo,
		producer:  cfg.Producer,
		interval:  cfg.Interval,
		batchSize: cfg.BatchSize,
		logger:    cfg.Logger,
	}
}

func (d *OutboxDispatcher) Start(ctx context.Context) {
	ticker := time.NewTicker(d.interval)
	defer ticker.Stop()

	d.logger.Info("outbox dispatcher started",
		"interval", d.interval,
		"batchSize", d.batchSize)

	for {
		select {
		case <-ctx.Done():
			d.logger.Info("outbox dispatcher stopped")
			return
		case <-ticker.C:
			d.processBatch(ctx)
		}
	}
}

func (d *OutboxDispatcher) processBatch(ctx context.Context) {
	// Start transaction
	tx, err := d.repo.BeginTx(ctx)
	if err != nil {
		d.logger.Error("failed to begin transaction", "error", err)
		return
	}
	defer func() {
		if err := tx.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
			d.logger.Error("failed to rollback transaction", "error", err)
		}
	}()

	// Getting unconfirmed messages with blocking
	messages, err := d.repo.FetchUnsentInTx(ctx, tx, d.batchSize)
	if err != nil {
		d.logger.Error("failed to fetch unsent messages", "error", err)
		return
	}

	if len(messages) == 0 {
		if err := tx.Commit(ctx); err != nil {
			d.logger.Error("failed to commit empty transaction", "error", err)
		}
		return
	}

	d.logger.Debug("processing outbox batch", "count", len(messages))

	// Processing every message
	processedIDs := make([]uuid.UUID, 0, len(messages))
	for _, m := range messages {
		if err := d.processMessage(ctx, m); err != nil {
			d.logger.Error("failed to process message, stopping batch", "message_id", m.ID, "error", err)
			break
		}
		processedIDs = append(processedIDs, m.ID)
	}

	// Releasing the locks for all processed messages
	if len(processedIDs) == 0 {
		d.logger.Info("no messages processed, rolling back transaction")
		return
	}

	if err := d.repo.MarkDispatchedBatchInTx(ctx, tx, processedIDs); err != nil {
		d.logger.Error("failed to mark messages as dispatched",
			"count", len(processedIDs), "error", err)
		return
	}

	if err := tx.Commit(ctx); err != nil {
		d.logger.Error("failed to commit transaction", "error", err)
		return
	}

	d.logger.Info("outbox batch processed", "total", len(messages), "successful", len(processedIDs))
}

func (d *OutboxDispatcher) processMessage(ctx context.Context, m domain.OutboxMessage) error {
	// Send to Kafka with timeout
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	// Using idempotent sending
	if err := d.producer.SendRaw(ctx, []byte(m.EventType), []byte(m.Payload)); err != nil {
		d.logger.Error("Failed to send message to Kafka",
			"message_id", m.ID,
			"event_type", m.EventType,
			"error", err)
		return fmt.Errorf("send to kafka failed: %w", err)
	}
	return nil
}
