package domain

import "time"

type QuotaAlert struct {
	SubscriberID string    `json:"subscriber_id"`
	AlertType    string    `json:"alert_type"`
	RemainingMB  int64     `json:"remaining_mb"`
	Timestamp    time.Time `json:"timestamp"`
}

const AlertTypeQuotaExhausted = "QUOTA_EXHAUSTED"
