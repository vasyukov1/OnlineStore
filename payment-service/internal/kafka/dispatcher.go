package kafka

import (
	"context"
	"log/slog"
	"time"

	"payment-service/internal/repository"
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

	d.logger.Info("outbox dispatcher started")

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
	msgs, err := d.repo.FetchUnsent(ctx, d.batchSize)
	if err != nil {
		d.logger.Error("failed to fetch unsent messages", "error", err)
		return
	}

	if len(msgs) == 0 {
		return
	}

	d.logger.Debug("processing outbox batch", "count", len(msgs))

	for _, m := range msgs {
		if err := d.producer.SendRaw(ctx, []byte(m.EventType), m.Payload); err != nil {
			d.logger.Error("failed to send message", "message_id", m.ID, "error", err)
			break // Stop on first error
		}
		if err := d.repo.MarkDispatched(ctx, m.ID); err != nil {
			d.logger.Error("failed to mark message as dispatched", "message_id", m.ID, "error", err)
		}
	}
}
