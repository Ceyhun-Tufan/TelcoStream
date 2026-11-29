package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"telco-stream/internal/domain"
	"time"

	"github.com/segmentio/kafka-go"
)

type AlertProducer interface {
	PublishAlert(ctx context.Context, alert domain.QuotaAlert) error
	Close() error
}

type kafkaAlertProducer struct {
	writer *kafka.Writer
}

func NewAlertProducer(brokers []string, topic string) AlertProducer {
	writer := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{}, // bildigimiz hash, topicleri parcalara ayirip performans kazanmak icin
		BatchSize:    100,           // toplu gonderilecek veri siniri
		BatchTimeout: 10 * time.Millisecond,
		RequiredAcks: kafka.RequireOne, // Leader broker diske yazdığında onay al ?
	}

	return &kafkaAlertProducer{
		writer: writer,
	}
}

func (p *kafkaAlertProducer) PublishAlert(ctx context.Context, alert domain.QuotaAlert) error {
	payload, err := json.Marshal(alert)
	if err != nil {
		return fmt.Errorf("failed to marshal alert: %w", err)
	}

	msg := kafka.Message{
		Key:   []byte(alert.SubscriberID), // Sıralama garantisi için kritik!
		Value: payload,
		Time:  time.Now(),
	}

	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("failed to write message to kafka: %w", err)
	}

	return nil
}

// Close producer bağlantısını güvenle kapatır.
func (p *kafkaAlertProducer) Close() error {
	return p.writer.Close()
}
