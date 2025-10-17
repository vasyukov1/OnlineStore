package main

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	httpSwagger "github.com/swaggo/http-swagger"
	"log"
	"net/http"
	"order-service/internal/config"
	"order-service/internal/delivery"
	_ "order-service/internal/docs"
	"order-service/internal/domain"
	"order-service/internal/infrastructure"
	"order-service/internal/kafka"
	"order-service/internal/repository"
	"os"
	"os/signal"
	"syscall"
	"time"
)

// @title Order Service
// @version 1.0
// @description Order Service is for creating and watching orders.
// @BasePath /
func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := config.Load()

	// Graceful shutdown handling
	go func() {
		sigChan := make(chan os.Signal, 1)
		signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
		<-sigChan
		cancel()
	}()

	// Database setup
	dbPool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Fatal("DB connection failed:", err)
	}
	defer dbPool.Close()

	if err := dbPool.Ping(ctx); err != nil {
		log.Fatal("DB ping failed:", err)
	}

	storage := repository.NewPgStorage(dbPool)

	// Kafka Producer setup
	var producer *kafka.Producer
	if len(cfg.Kafka.Brokers) > 0 && cfg.Kafka.Topic != "" {
		producerConfig := config.ProducerConfig{
			Brokers:     cfg.Kafka.Brokers,
			Topic:       cfg.Kafka.Topic,
			Timeout:     cfg.Kafka.Producer.Timeout,
			MaxRetries:  cfg.Kafka.Producer.MaxRetries,
			Idempotent:  cfg.Kafka.Producer.Idempotent,
			Compression: cfg.Kafka.Producer.Compression,
		}

		producer, err = kafka.NewProducer(producerConfig)
		if err != nil {
			log.Printf("Kafka producer creation failed: %v", err)
			log.Println("Continuing in synchronous mode without Kafka")
		} else {
			defer producer.Close()
			log.Printf("Kafka producer connected to brokers: %v", cfg.Kafka.Brokers)
		}
		defer producer.Close()
	} else {
		log.Println("Kafka brokers not configured, running in synchronous mode")
	}

	// Outbox Dispatcher setup
	outboxRepo := repository.NewOutboxRepo(dbPool)
	if producer != nil {
		if err := producer.HealthCheck(context.Background()); err != nil {
			log.Printf("WARNING: Kafka health check failed: %v", err)
		} else {
			log.Println("Kafka producer health check passed")
		}

		dispatcherConfig := kafka.OutboxDispatcherConfig{
			Repo:      outboxRepo,
			Producer:  producer,
			Interval:  cfg.Kafka.Outbox.Interval,
			BatchSize: cfg.Kafka.Outbox.BatchSize,
			Logger:    nil,
		}

		dispatcher := kafka.NewOutboxDispatcher(dispatcherConfig)
		go dispatcher.Start(ctx)
		log.Printf("Outbox dispatcher started with interval: %v, batch size: %d",
			cfg.Kafka.Outbox.Interval, cfg.Kafka.Outbox.BatchSize)
	}

	// Business logic setup
	orderService := infrastructure.NewServer(storage, producer, outboxRepo)
	handler := delivery.NewHandler(orderService)
	mux := delivery.NewRouter(handler)

	// Swagger setup
	mux.Handle("/swagger/", httpSwagger.WrapHandler)

	// Kafka Consumer setup
	if len(cfg.Kafka.Brokers) > 0 && cfg.Kafka.TopicResponses != "" {
		handlerKafka := func(msg domain.InboxMessage) error {
			ctx := context.Background()

			switch msg.EventType {
			case "PaymentSucceeded":
				var evt domain.PaymentSucceededEvent
				if err := json.Unmarshal(msg.Payload, &evt); err != nil {
					return fmt.Errorf("failed to unmarshal PaymentSucceeded: %w", err)
				}
				orderID, err := uuid.Parse(evt.OrderID)
				if err != nil {
					return fmt.Errorf("invalid order ID in PaymentSucceeded: %w", err)
				}
				return orderService.UpdateOrderStatus(ctx, orderID, domain.StatusPaid)

			case "PaymentFailed":
				var evt domain.PaymentFailedEvent
				if err := json.Unmarshal(msg.Payload, &evt); err != nil {
					return fmt.Errorf("failed to unmarshal PaymentFailed: %w", err)
				}
				orderID, err := uuid.Parse(evt.OrderID)
				if err != nil {
					return fmt.Errorf("invalid order ID in PaymentFailed: %w", err)
				}
				return orderService.UpdateOrderStatus(ctx, orderID, domain.StatusFailed)

			default:
				log.Printf("Unknown event type received: %s", msg.EventType)
				return nil
			}
		}

		inboxRepo := repository.NewInboxRepo(dbPool)
		consumerConfig := config.ConsumerConfig{
			Brokers:        cfg.Kafka.Brokers,
			Topic:          cfg.Kafka.TopicResponses,
			GroupID:        cfg.Kafka.ConsumerGroupID,
			Timeout:        cfg.Kafka.Consumer.Timeout,
			MinBytes:       cfg.Kafka.Consumer.MinBytes,
			MaxBytes:       cfg.Kafka.Consumer.MaxBytes,
			MaxWait:        cfg.Kafka.Consumer.MaxWait,
			CommitInterval: 1 * time.Second,
			Logger:         nil,
		}

		consumer, err := kafka.NewConsumer(consumerConfig, inboxRepo, handlerKafka)
		if err != nil {
			log.Printf("Failed to create Kafka consumer: %v", err)
		} else {
			go consumer.Start(ctx)
			defer consumer.Close()

			log.Printf("Kafka consumer started for topic: %s, group: %s",
				cfg.Kafka.TopicResponses, cfg.Kafka.ConsumerGroupID)
		}
	}

	// HTTP Server with graceful shutdown
	httpServer := &http.Server{
		Addr:    cfg.Port,
		Handler: mux,
	}

	go func() {
		log.Printf("Starting HTTP server on port %s", cfg.Port)
		log.Printf("Swagger available at http://localhost%s/swagger/index.html", cfg.Port)

		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP server failed: %v", err)
		}
	}()

	<-ctx.Done()

	// Graceful shutdown
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()

	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP server shutdown error: %v", err)
	}

	log.Println("Service stopped gracefully")
}
