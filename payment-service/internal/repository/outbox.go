package repository

import (
	"context"
	"github.com/jackc/pgx/v5/pgxpool"
	"time"

	"github.com/google/uuid"
	"payment-service/internal/domain"
)

type OutboxRepo struct {
	pool *pgxpool.Pool
}

func NewOutboxRepo(pool *pgxpool.Pool) *OutboxRepo {
	return &OutboxRepo{pool: pool}
}

func (r *OutboxRepo) Save(ctx context.Context, msg *domain.OutboxMessage) error {
	query := `INSERT INTO outbox (id, occurred_at, event_type, payload) VALUES ($1, $2, $3, $4)`
	_, err := r.pool.Exec(ctx, query, msg.ID, msg.OccurredAt, msg.EventType, msg.Payload)
	return err
}

func (r *OutboxRepo) FetchUnsent(ctx context.Context, limit int) ([]domain.OutboxMessage, error) {
	const sql = `
        SELECT id, occurred_at, event_type, payload
          FROM outbox
         WHERE dispatched_at IS NULL
      ORDER BY occurred_at
         LIMIT $1
    `
	rows, err := r.pool.Query(ctx, sql, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var msgs []domain.OutboxMessage
	for rows.Next() {
		var m domain.OutboxMessage
		if err := rows.Scan(&m.ID, &m.OccurredAt, &m.EventType, &m.Payload); err != nil {
			return nil, err
		}
		msgs = append(msgs, m)
	}
	return msgs, rows.Err()
}

func (r *OutboxRepo) MarkDispatched(ctx context.Context, id uuid.UUID) error {
	const sql = `
        UPDATE outbox SET dispatched_at = $1 WHERE id = $2
    `
	_, err := r.pool.Exec(ctx, sql, time.Now().UTC(), id)
	return err
}
