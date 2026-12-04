package quota

import (
	"context"
	"fmt"
	"time"

	"telco-stream/internal/domain"
	"telco-stream/internal/kafka"
	"telco-stream/pkg/telemetry"

	"github.com/redis/go-redis/v9"
)

// test yazarken her seferinde redis calistirmak yerine mock yapabilmemizi sagliyor
// interface oldugu icin redis olmasa da ayni methodu implement etmemiz yetiyor
type QuotaStore interface {
	DecrQuota(ctx context.Context, subscriberID string, amountMB int64) (int64, error)
}

type redisQuotaStore struct {
	client *redis.Client
}

func NewRedisQuotaStore(client *redis.Client) QuotaStore {
	return &redisQuotaStore{client: client}
}

func (s *redisQuotaStore) DecrQuota(ctx context.Context, subscriberID string, amountMB int64) (int64, error) {
	key := fmt.Sprintf("quota:subscriber:%s", subscriberID)
	newBalance, err := s.client.DecrBy(ctx, key, amountMB).Result()
	if err != nil {
		return 0, fmt.Errorf("redis decrby failed for %s: %w", key, err)
	}
	return newBalance, nil
}

// Engine, gelen CDR'ın kotasını düşer ve eşik geçildiyse alarm üretir.
type Engine struct {
	store         QuotaStore
	alertProducer kafka.AlertProducer
}

func NewEngine(store QuotaStore, alertProducer kafka.AlertProducer) *Engine {
	return &Engine{
		store:         store,
		alertProducer: alertProducer,
	}
}

func (e *Engine) ProcessCDR(ctx context.Context, event domain.CDREvent) error {
	newBalance, err := e.store.DecrQuota(ctx, event.SubscriberID, event.DataUsedMB)
	if err != nil {
		return fmt.Errorf("failed to decrement quota for %s: %w", event.SubscriberID, err)
	}

	prevBalance := newBalance + event.DataUsedMB
	if prevBalance > 0 && newBalance <= 0 { // bunun sebebi tekrar tekrar bildirim gonderilmesini onlemek
		alert := domain.QuotaAlert{
			SubscriberID: event.SubscriberID,
			AlertType:    domain.AlertTypeQuotaExhausted,
			RemainingMB:  newBalance,
			Timestamp:    time.Now().UTC(),
		}
		if err := e.alertProducer.PublishAlert(ctx, alert); err != nil {
			return fmt.Errorf("failed to publish quota alert for %s: %w", event.SubscriberID, err)
		}
		telemetry.QuotaAlertsTotal.WithLabelValues(alert.AlertType).Inc()
	}

	return nil
}
