package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"log"
	"payment-service/internal/domain"
	"payment-service/internal/infrastructure"
	"time"

	"payment-service/internal/repository"
)

type ConsumerConfig struct {
	Brokers        []string
	Topic          string
	GroupID        string
	Timeout        time.Duration
	CommitInterval time.Duration
}

type Consumer struct {
	reader     *kafka.Reader
	inboxRepo  *repository.InboxRepo
	outboxRepo *repository.OutboxRepo
	server     *infrastructure.Server
}

func NewConsumer(cfg ConsumerConfig, inboxRepo *repository.InboxRepo, outboxRepo *repository.OutboxRepo, server *infrastructure.Server) *Consumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        cfg.Brokers,
		Topic:          cfg.Topic,
		GroupID:        cfg.GroupID,
		CommitInterval: cfg.CommitInterval,
		StartOffset:    kafka.FirstOffset,
	})

	return &Consumer{
		reader:     reader,
		inboxRepo:  inboxRepo,
		outboxRepo: outboxRepo,
		server:     server,
	}
}

func (c *Consumer) Start(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
			if err := c.processMessage(ctx); err != nil {
				log.Printf("Failed to process message: %v", err)
				time.Sleep(1 * time.Second)
			}
		}
	}
}

func (c *Consumer) processMessage(ctx context.Context) error {
	msgCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	msg, err := c.reader.FetchMessage(msgCtx)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return nil
		}
		return err
	}

	log.Printf("Received OrderCreated event: %s", string(msg.Value))

	var orderEvt domain.OrderCreatedEvent
	if err := json.Unmarshal(msg.Value, &orderEvt); err != nil {
		return fmt.Errorf("failed to unmarshal OrderCreated: %w", err)
	}

	inboxMsg := &domain.InboxMessage{
		ID:         generateMessageID(msg),
		ReceivedAt: time.Now().UTC(),
		EventType:  "OrderCreated",
		Payload:    msg.Value,
		Source:     msg.Topic,
	}

	saved, err := c.inboxRepo.SaveIfNotExists(ctx, inboxMsg)
	if err != nil {
		return fmt.Errorf("failed to save inbox message: %w", err)
	}

	if !saved {
		log.Printf("Message already processed: %s", inboxMsg.ID)
		return c.reader.CommitMessages(ctx, msg)
	}

	userID, err := uuid.Parse(orderEvt.UserID)
	if err != nil {
		return fmt.Errorf("invalid user ID: %w", err)
	}

	_, err = c.server.Withdraw(ctx, domain.WithdrawRequest{
		AccountID: userID,
		Amount:    orderEvt.Amount,
	})

	var outEventType string
	var outPayload []byte

	if err == nil {
		successEvent := domain.PaymentSucceededEvent{
			OrderID: orderEvt.OrderID,
			Amount:  orderEvt.Amount,
		}
		outEventType = "PaymentSucceeded"
		outPayload, _ = json.Marshal(successEvent)
		log.Printf("Payment succeeded for order: %s", orderEvt.OrderID)
	} else {
		failedEvent := domain.PaymentFailedEvent{
			OrderID: orderEvt.OrderID,
			Reason:  err.Error(),
		}
		outEventType = "PaymentFailed"
		outPayload, _ = json.Marshal(failedEvent)
		log.Printf("Payment failed for order: %s, reason: %v", orderEvt.OrderID, err)
	}

	outboxMsg := &domain.OutboxMessage{
		ID:         uuid.New(),
		OccurredAt: time.Now().UTC(),
		EventType:  outEventType,
		Payload:    outPayload,
	}

	if err := c.outboxRepo.Save(ctx, outboxMsg); err != nil {
		return fmt.Errorf("failed to save outbox message: %w", err)
	}

	if err := c.reader.CommitMessages(ctx, msg); err != nil {
		return fmt.Errorf("failed to commit message: %w", err)
	}

	return nil
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}

func generateMessageID(msg kafka.Message) string {
	return fmt.Sprintf("%s-%d-%d", msg.Topic, msg.Partition, msg.Offset)
}
