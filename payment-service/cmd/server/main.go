package main

import (
	"context"
	"github.com/jackc/pgx/v5/pgxpool"
	httpSwagger "github.com/swaggo/http-swagger"
	"log"
	"net/http"
	"os"
	"os/signal"
	"payment-service/internal/config"
	"payment-service/internal/delivery"
	_ "payment-service/internal/docs"
	"payment-service/internal/infrastructure"
	"payment-service/internal/kafka"
	"payment-service/internal/repository"
	"syscall"
	"time"
)

// @title Payment Service
// @version 1.0
// @description Payment Service is for creating, top up and watching accounts.
// @BasePath /
func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := config.Load()

	// Graceful shutdown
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
	inboxRepo := repository.NewInboxRepo(dbPool)
	outboxRepo := repository.NewOutboxRepo(dbPool)

	// Kafka for response
	var producer *kafka.Producer
	if len(cfg.Kafka.Brokers) > 0 {
		producerConfig := kafka.ProducerConfig{
			Brokers:    cfg.Kafka.Brokers,
			Topic:      cfg.Kafka.TopicResponses,
			Timeout:    cfg.Kafka.Producer.Timeout,
			MaxRetries: cfg.Kafka.Producer.MaxRetries,
		}

		producer, err = kafka.NewProducer(producerConfig)
		if err != nil {
			log.Printf("Kafka producer creation failed: %v", err)
		} else {
			defer producer.Close()
			log.Printf("Kafka producer connected to brokers: %v", cfg.Kafka.Brokers)
		}
	}

	// Outbox Dispatcher
	if producer != nil {
		dispatcherConfig := kafka.OutboxDispatcherConfig{
			Repo:      outboxRepo,
			Producer:  producer,
			Interval:  cfg.Kafka.Outbox.Interval,
			BatchSize: cfg.Kafka.Outbox.BatchSize,
		}

		dispatcher := kafka.NewOutboxDispatcher(dispatcherConfig)
		go dispatcher.Start(ctx)
		log.Printf("Outbox dispatcher started")
	}

	// Business logic
	server := infrastructure.NewServer(storage)

	// Kafka Consumer для OrderCreated событий
	if len(cfg.Kafka.Brokers) > 0 {
		consumerConfig := kafka.ConsumerConfig{
			Brokers:        cfg.Kafka.Brokers,
			Topic:          cfg.Kafka.Topic, // orders
			GroupID:        cfg.Kafka.ConsumerGroupID,
			Timeout:        30 * time.Second,
			CommitInterval: 1 * time.Second,
		}

		consumer := kafka.NewConsumer(consumerConfig, inboxRepo, outboxRepo, server)
		go consumer.Start(ctx)
		defer consumer.Close()

		log.Printf("Kafka consumer started for topic: %s", cfg.Kafka.Topic)
	}

	// HTTP Server
	handler := delivery.NewHandler(server)
	mux := delivery.NewRouter(handler)
	mux.Handle("/swagger/", httpSwagger.WrapHandler)

	httpServer := &http.Server{
		Addr:    cfg.Port,
		Handler: mux,
	}

	go func() {
		log.Printf("Payment service starting on port %s", cfg.Port)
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

	log.Println("Payment service stopped gracefully")
}
