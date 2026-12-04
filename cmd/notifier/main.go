package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"telco-stream/internal/domain"
	"telco-stream/internal/kafka"
)

const (
	alertTopic      = "quota-alerts"
	consumerGroupID = "notifier-group"
	commitTimeout   = 5 * time.Second
)

func main() {
	log.Println("Starting Notification Consumer Service...")

	kafkaBrokers := []string{"localhost:9092"}
	consumer := kafka.NewConsumer(kafkaBrokers, alertTopic, consumerGroupID)
	defer func() {
		if err := consumer.Close(); err != nil {
			log.Printf("failed to close notifier kafka consumer: %v", err)
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer close(done)
		for {
			msg, err := consumer.FetchMessage(ctx)
			if err != nil {
				if errors.Is(err, context.Canceled) {
					log.Println("Notifier consumer loop stopped due to shutdown.")
					return
				}
				log.Printf("failed to fetch alert message: %v", err)
				continue
			}

			var alert domain.QuotaAlert
			if err := json.Unmarshal(msg.Value, &alert); err != nil {
				log.Printf("poison pill alert json at partition=%d offset=%d: %v", msg.Partition, msg.Offset, err)
			} else {
				dispatchSMSNotification(alert)
			}

			commitCtx, cancelCommit := context.WithTimeout(context.Background(), commitTimeout)
			if err := consumer.CommitMessages(commitCtx, msg); err != nil {
				log.Printf("failed to commit alert offset partition=%d offset=%d: %v", msg.Partition, msg.Offset, err)
			}
			cancelCommit()
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	<-quit
	log.Println("Shutdown signal received, stopping Notification Consumer...")
	cancel()
	<-done
	log.Println("Notification Consumer service stopped safely.")
}

func dispatchSMSNotification(alert domain.QuotaAlert) {
	log.Printf(
		"[SMS/WEBHOOK SIMULATION] subscriber=%s type=%s remaining_mb=%d timestamp=%s",
		alert.SubscriberID,
		alert.AlertType,
		alert.RemainingMB,
		alert.Timestamp.Format(time.RFC3339),
	)
}
