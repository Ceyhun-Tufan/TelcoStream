package quota

import (
	"context"
	"errors"
	"testing"

	"telco-stream/internal/domain"
)

type mockQuotaStore struct {
	balances map[string]int64
	err      error
}

func (m *mockQuotaStore) DecrQuota(_ context.Context, subscriberID string, amountMB int64) (int64, error) {
	if m.err != nil {
		return 0, m.err
	}
	m.balances[subscriberID] -= amountMB
	return m.balances[subscriberID], nil
}

type mockAlertProducer struct {
	alerts []domain.QuotaAlert
	err    error
}

func (m *mockAlertProducer) PublishAlert(_ context.Context, alert domain.QuotaAlert) error {
	if m.err != nil {
		return m.err
	}
	m.alerts = append(m.alerts, alert)
	return nil
}

func (m *mockAlertProducer) Close() error {
	return nil
}

func TestEngine_ProcessCDR(t *testing.T) {
	ctx := context.Background()

	t.Run("normal deduction above zero emits no alert", func(t *testing.T) {
		store := &mockQuotaStore{balances: map[string]int64{"5321112233": 100}}
		alerts := &mockAlertProducer{}
		engine := NewEngine(store, alerts)

		err := engine.ProcessCDR(ctx, domain.CDREvent{
			EventID:      "evt-1",
			SubscriberID: "5321112233",
			DataUsedMB:   40,
			CellTowerID:  "IST-01",
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got := store.balances["5321112233"]; got != 60 {
			t.Fatalf("expected balance 60, got %d", got)
		}
		if len(alerts.alerts) != 0 {
			t.Fatalf("expected 0 alerts, got %d", len(alerts.alerts))
		}
	})

	t.Run("exact zero crossing emits single alert", func(t *testing.T) {
		store := &mockQuotaStore{balances: map[string]int64{"5321112233": 50}}
		alerts := &mockAlertProducer{}
		engine := NewEngine(store, alerts)

		err := engine.ProcessCDR(ctx, domain.CDREvent{
			EventID:      "evt-2",
			SubscriberID: "5321112233",
			DataUsedMB:   50,
			CellTowerID:  "IST-01",
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(alerts.alerts) != 1 {
			t.Fatalf("expected 1 alert, got %d", len(alerts.alerts))
		}
		a := alerts.alerts[0]
		if a.SubscriberID != "5321112233" || a.AlertType != domain.AlertTypeQuotaExhausted || a.RemainingMB != 0 {
			t.Fatalf("unexpected alert payload: %+v", a)
		}
	})

	t.Run("crossing to negative emits once and suppresses subsequent duplicates", func(t *testing.T) {
		store := &mockQuotaStore{balances: map[string]int64{"5321112233": 40}}
		alerts := &mockAlertProducer{}
		engine := NewEngine(store, alerts)

		// 1. geçiş: 40 -> -20 (alarm üretmeli)
		if err := engine.ProcessCDR(ctx, domain.CDREvent{SubscriberID: "5321112233", DataUsedMB: 60}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(alerts.alerts) != 1 || alerts.alerts[0].RemainingMB != -20 {
			t.Fatalf("expected 1 alert with RemainingMB=-20, got %+v", alerts.alerts)
		}

		// 2. kullanım: -20 -> -70 (zaten bitmişti, tekrar alarm üretmemeli)
		if err := engine.ProcessCDR(ctx, domain.CDREvent{SubscriberID: "5321112233", DataUsedMB: 50}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(alerts.alerts) != 1 {
			t.Fatalf("expected duplicate alert to be suppressed (still 1), got %d", len(alerts.alerts))
		}
	})

	t.Run("missing key starting at zero does not emit false exhaustion alert", func(t *testing.T) {
		store := &mockQuotaStore{balances: map[string]int64{}}
		alerts := &mockAlertProducer{}
		engine := NewEngine(store, alerts)

		if err := engine.ProcessCDR(ctx, domain.CDREvent{SubscriberID: "new-sub", DataUsedMB: 25}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(alerts.alerts) != 0 {
			t.Fatalf("expected 0 alerts for zero-initialized key, got %d", len(alerts.alerts))
		}
	})

	t.Run("store error is propagated", func(t *testing.T) {
		storeErr := errors.New("redis connection refused")
		store := &mockQuotaStore{err: storeErr}
		alerts := &mockAlertProducer{}
		engine := NewEngine(store, alerts)

		err := engine.ProcessCDR(ctx, domain.CDREvent{SubscriberID: "5321112233", DataUsedMB: 10})
		if !errors.Is(err, storeErr) {
			t.Fatalf("expected wrapped store error, got %v", err)
		}
		if len(alerts.alerts) != 0 {
			t.Fatalf("expected 0 alerts on store error, got %d", len(alerts.alerts))
		}
	})

	t.Run("alert producer error is propagated", func(t *testing.T) {
		pubErr := errors.New("kafka broker unreachable")
		store := &mockQuotaStore{balances: map[string]int64{"5321112233": 10}}
		alerts := &mockAlertProducer{err: pubErr}
		engine := NewEngine(store, alerts)

		err := engine.ProcessCDR(ctx, domain.CDREvent{SubscriberID: "5321112233", DataUsedMB: 20})
		if !errors.Is(err, pubErr) {
			t.Fatalf("expected wrapped alert producer error, got %v", err)
		}
	})
}
