package repository

import (
	"context"
	"github.com/jackc/pgx/v5/pgxpool"
	"time"

	"github.com/google/uuid"
	"order-service/internal/domain"
)

type InboxRepo struct {
	pool *pgxpool.Pool
}

func NewInboxRepo(pool *pgxpool.Pool) *InboxRepo {
	return &InboxRepo{pool}
}

func (r *InboxRepo) SaveIfNotExists(ctx context.Context, msg *domain.InboxMessage) (bool, error) {
	const sql = `
        INSERT INTO inbox (id, received_at, event_type, payload, source, partition_num, offset_num)
        VALUES ($1, $2, $3, $4, $5, $6, $7)
      ON CONFLICT (id) DO NOTHING
    `
	result, err := r.pool.Exec(ctx, sql,
		msg.ID, msg.ReceivedAt, msg.EventType, msg.Payload,
		msg.Source, msg.Partition, msg.Offset,
	)
	if err != nil {
		return false, err
	}
	return result.RowsAffected() > 0, nil
}

func (r *InboxRepo) Get(ctx context.Context, id uuid.UUID) (*domain.InboxMessage, error) {
	const sql = `
        SELECT id, received_at, event_type, payload, processed_at
          FROM inbox
         WHERE id = $1
    `
	row := r.pool.QueryRow(ctx, sql, id)
	var m domain.InboxMessage
	if err := row.Scan(&m.ID, &m.ReceivedAt, &m.EventType, &m.Payload, &m.ProcessedAt); err != nil {
		return nil, err
	}
	return &m, nil
}

func (r *InboxRepo) MarkProcessed(ctx context.Context, id string) error {
	const sql = `
        UPDATE inbox
           SET processed_at = $1
         WHERE id = $2
    `
	_, err := r.pool.Exec(ctx, sql, time.Now().UTC(), id)
	return err
}
