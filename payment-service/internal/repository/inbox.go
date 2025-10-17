package repository

import (
	"context"
	"github.com/jackc/pgx/v5/pgxpool"
	"time"

	"github.com/google/uuid"
	"payment-service/internal/domain"
)

type InboxRepo struct {
	pool *pgxpool.Pool
}

func NewInboxRepo(pool *pgxpool.Pool) *InboxRepo {
	return &InboxRepo{pool: pool}
}

func (r *InboxRepo) SaveIfNotExists(ctx context.Context, msg *domain.InboxMessage) (bool, error) {
	query := `
        INSERT INTO inbox (id, received_at, event_type, payload)
        VALUES ($1, $2, $3, $4)
      ON CONFLICT (id) DO NOTHING
    `
	result, err := r.pool.Exec(ctx, query,
		msg.ID, msg.ReceivedAt, msg.EventType, msg.Payload,
	)
	if err != nil {
		return false, err
	}
	return result.RowsAffected() > 0, nil
}

func (r *InboxRepo) MarkProcessed(ctx context.Context, id uuid.UUID) error {
	query := `UPDATE inbox SET processed_at = $1 WHERE id = $2`
	_, err := r.pool.Exec(ctx, query, time.Now().UTC(), id)
	return err
}
