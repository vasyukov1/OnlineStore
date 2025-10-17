package infrastructure

import (
	"context"
	"encoding/json"
	"fmt"
	"order-service/internal/kafka"
	"order-service/internal/repository"
	"time"

	"github.com/google/uuid"
	"order-service/internal/domain"
)

type Server struct {
	storage    domain.Storage
	producer   *kafka.Producer
	outboxRepo *repository.OutboxRepo
}

func NewServer(storage domain.Storage, producer *kafka.Producer, outboxRepo *repository.OutboxRepo) *Server {
	return &Server{
		storage:    storage,
		producer:   producer,
		outboxRepo: outboxRepo,
	}
}

func (s *Server) Create(ctx context.Context, req domain.CreateOrderRequest) (*domain.Order, error) {
	if req.Amount <= 0 {
		return nil, domain.ErrInvalidAmount
	}
	userID, err := uuid.Parse(req.UserID)
	if err != nil {
		return nil, domain.ErrInvalidUserID
	}

	// Start transaction
	tx, err := s.storage.BeginTx(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	now := time.Now().UTC()
	o := &domain.Order{
		ID:          uuid.New(),
		UserID:      userID,
		Amount:      req.Amount,
		Description: req.Description,
		Status:      domain.StatusPending,
		CreatedAt:   now,
		UpdatedAt:   now,
	}

	if err := s.storage.Save(ctx, tx, o); err != nil {
		return nil, fmt.Errorf("failed to save order: %w", err)
	}

	// Create event for Outbox in the same transaction
	event := domain.OrderCreatedEvent{
		OrderID:     o.ID.String(),
		UserID:      o.UserID.String(),
		Amount:      o.Amount,
		Description: o.Description,
		CreatedAt:   o.CreatedAt.Format(time.RFC3339),
	}

	eventData, err := json.Marshal(event)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal event: %w", err)
	}

	outboxMsg := &domain.OutboxMessage{
		ID:         uuid.New(),
		OccurredAt: now,
		EventType:  "OrderCreated",
		Payload:    eventData,
	}

	if err := s.outboxRepo.Save(ctx, tx, outboxMsg); err != nil {
		return nil, fmt.Errorf("failed to save outbox message: %w", err)
	}

	// Commit transaction
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("failed to commit transaction: %w", err)
	}

	return o, nil
}

func (s *Server) List(ctx context.Context) ([]domain.Order, error) {
	return s.storage.GetAll(ctx)
}

func (s *Server) GetByID(ctx context.Context, id uuid.UUID) (*domain.Order, error) {
	return s.storage.GetByID(ctx, id)
}

func (s *Server) UpdateOrderStatus(ctx context.Context, orderID uuid.UUID, status domain.OrderStatus) error {
	o, err := s.storage.GetByID(ctx, orderID)
	if err != nil {
		return err
	}
	o.Status = status
	o.UpdatedAt = time.Now().UTC()
	return s.storage.UpdateStatus(ctx, o)
}
