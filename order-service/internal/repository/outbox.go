package repository

import (
	"context"
	"github.com/jackc/pgx/v5/pgxpool"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"order-service/internal/domain"
)

type OutboxRepo struct {
	pool *pgxpool.Pool
}

func NewOutboxRepo(pool *pgxpool.Pool) *OutboxRepo {
	return &OutboxRepo{pool}
}

func (r *OutboxRepo) Save(ctx context.Context, tx pgx.Tx, msg *domain.OutboxMessage) error {
	const sql = `
        INSERT INTO outbox (id, occurred_at, event_type, payload)
        VALUES ($1, $2, $3, $4)
    `
	_, err := tx.Exec(ctx, sql,
		msg.ID, msg.OccurredAt, msg.EventType, msg.Payload,
	)
	return err
}

func (r *OutboxRepo) BeginTx(ctx context.Context) (pgx.Tx, error) {
	return r.pool.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadWrite,
	})
}

func (r *OutboxRepo) FetchUnsentInTx(ctx context.Context, tx pgx.Tx, limit int) ([]domain.OutboxMessage, error) {
	const sql = `
        SELECT id, occurred_at, event_type, payload
          FROM outbox
        WHERE dispatched_at IS NULL
      	ORDER BY occurred_at
        LIMIT $1
        FOR UPDATE SKIP LOCKED
    `
	rows, err := tx.Query(ctx, sql, limit)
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

func (r *OutboxRepo) MarkDispatchedBatchInTx(ctx context.Context, tx pgx.Tx, ids []uuid.UUID) error {
	if len(ids) == 0 {
		return nil
	}

	query := `UPDATE outbox SET dispatched_at = $1 WHERE id = ANY ($2)`
	_, err := tx.Exec(ctx, query, time.Now().UTC(), ids)
	return err
}
