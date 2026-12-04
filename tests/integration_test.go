//go:build integration

package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"telco-stream/internal/api"
	"telco-stream/internal/domain"
	"telco-stream/internal/kafka"
	"telco-stream/internal/quota"
	"telco-stream/internal/ratelimit"
	"telco-stream/internal/storage"
	"telco-stream/internal/worker"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/redis/go-redis/v9"
	kafkago "github.com/segmentio/kafka-go"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

func startRedis(t *testing.T, ctx context.Context) *redis.Client {
	t.Helper()
	ctr, err := testcontainers.Run(ctx, "redis:7-alpine",
		testcontainers.WithExposedPorts("6379/tcp"),
		testcontainers.WithWaitStrategy(wait.ForListeningPort("6379/tcp").WithStartupTimeout(30*time.Second)),
	)
	if err != nil {
		t.Fatalf("failed to start redis container: %v", err)
	}
	t.Cleanup(func() {
		_ = testcontainers.TerminateContainer(ctr)
	})

	endpoint, err := ctr.Endpoint(ctx, "")
	if err != nil {
		t.Fatalf("failed to get redis endpoint: %v", err)
	}

	rdb := redis.NewClient(&redis.Options{Addr: endpoint})
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

func startPostgres(t *testing.T, ctx context.Context) *pgxpool.Pool {
	t.Helper()
	ctr, err := testcontainers.Run(ctx, "postgres:16-alpine",
		testcontainers.WithExposedPorts("5432/tcp"),
		testcontainers.WithEnv(map[string]string{
			"POSTGRES_USER":     "postgres",
			"POSTGRES_PASSWORD": "postgres",
			"POSTGRES_DB":       "telco_stream",
		}),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(45*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("failed to start postgres container: %v", err)
	}
	t.Cleanup(func() {
		_ = testcontainers.TerminateContainer(ctr)
	})

	host, err := ctr.Host(ctx)
	if err != nil {
		t.Fatalf("failed to get postgres host: %v", err)
	}
	port, err := ctr.MappedPort(ctx, "5432/tcp")
	if err != nil {
		t.Fatalf("failed to get postgres port: %v", err)
	}

	dsn := fmt.Sprintf("postgres://postgres:postgres@%s:%s/telco_stream?sslmode=disable", host, port.Port())
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("failed to connect to postgres: %v", err)
	}
	t.Cleanup(func() { pool.Close() })

	migrationSQL, err := os.ReadFile(filepath.Join("..", "deployments", "migrations", "001_create_cdr_events.sql"))
	if err != nil {
		t.Fatalf("failed to read migration file: %v", err)
	}
	if _, err := pool.Exec(ctx, string(migrationSQL)); err != nil {
		t.Fatalf("failed to apply migration: %v", err)
	}

	return pool
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to allocate free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func startKafka(t *testing.T, ctx context.Context) []string {
	t.Helper()
	hostPort := freePort(t)
	advertised := fmt.Sprintf("PLAINTEXT://localhost:%d", hostPort)

	ctr, err := testcontainers.Run(ctx, "apache/kafka:latest",
		testcontainers.WithExposedPorts("9092/tcp"),
		testcontainers.WithHostConfigModifier(func(hc *container.HostConfig) {
			hc.PortBindings = network.PortMap{
				network.MustParsePort("9092/tcp"): []network.PortBinding{
					{
						HostIP:   netip.MustParseAddr("127.0.0.1"),
						HostPort: fmt.Sprintf("%d", hostPort),
					},
				},
			}
		}),
		testcontainers.WithEnv(map[string]string{
			"KAFKA_NODE_ID":                                "1",
			"KAFKA_PROCESS_ROLES":                          "broker,controller",
			"KAFKA_LISTENERS":                              "PLAINTEXT://:9092,CONTROLLER://:9093",
			"KAFKA_ADVERTISED_LISTENERS":                   advertised,
			"KAFKA_CONTROLLER_LISTENER_NAMES":              "CONTROLLER",
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":         "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
			"KAFKA_CONTROLLER_QUORUM_VOTERS":               "1@localhost:9093",
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":       "1",
			"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
			"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":          "1",
			"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":       "0",
		}),
		testcontainers.WithWaitStrategy(
			wait.ForLog("Kafka Server started").WithStartupTimeout(60*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("failed to start kafka container: %v", err)
	}
	t.Cleanup(func() {
		_ = testcontainers.TerminateContainer(ctr)
	})

	return []string{fmt.Sprintf("localhost:%d", hostPort)}
}

func createTopics(t *testing.T, broker string, topics ...string) {
	t.Helper()
	conn, err := kafkago.Dial("tcp", broker)
	if err != nil {
		t.Fatalf("failed to dial kafka broker: %v", err)
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		t.Fatalf("failed to get kafka controller: %v", err)
	}
	ctrlConn, err := kafkago.Dial("tcp", fmt.Sprintf("%s:%d", controller.Host, controller.Port))
	if err != nil {
		t.Fatalf("failed to dial kafka controller: %v", err)
	}
	defer ctrlConn.Close()

	configs := make([]kafkago.TopicConfig, 0, len(topics))
	for _, topic := range topics {
		configs = append(configs, kafkago.TopicConfig{
			Topic:             topic,
			NumPartitions:     3,
			ReplicationFactor: 1,
		})
	}
	if err := ctrlConn.CreateTopics(configs...); err != nil {
		t.Fatalf("failed to create kafka topics: %v", err)
	}
}

func eventually(t *testing.T, timeout, interval time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(interval)
	}
	t.Fatalf("condition not met within %s: %s", timeout, msg)
}

func TestIntegration_RateLimiterSlidingWindow(t *testing.T) {
	ctx := context.Background()
	rdb := startRedis(t, ctx)

	luaBytes, err := os.ReadFile(filepath.Join("..", "scripts", "rate_limiter.lua"))
	if err != nil {
		t.Fatalf("failed to read rate_limiter.lua: %v", err)
	}
	script := redis.NewScript(string(luaBytes))
	limiter := ratelimit.NewLimiter(rdb, script, 5, 500*time.Millisecond)

	const totalRequests = 20
	var allowed atomic.Int32
	var rejected atomic.Int32

	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < totalRequests; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ok, err := limiter.Allow(ctx, "5321112233")
			if err != nil {
				t.Errorf("Allow returned error: %v", err)
				return
			}
			if ok {
				allowed.Add(1)
			} else {
				rejected.Add(1)
			}
		}()
	}

	close(start)
	wg.Wait()

	if got := allowed.Load(); got != 5 {
		t.Fatalf("expected exactly 5 allowed requests, got %d", got)
	}
	if got := rejected.Load(); got != 15 {
		t.Fatalf("expected exactly 15 rejected requests, got %d", got)
	}

	// After sliding window expires, subscriber should be allowed again.
	eventually(t, 2*time.Second, 50*time.Millisecond, func() bool {
		ok, err := limiter.Allow(ctx, "5321112233")
		return err == nil && ok
	}, "expected rate limiter to allow request after sliding window expiry")
}

func TestIntegration_PostgresBatchWriter(t *testing.T) {
	ctx := context.Background()
	pool := startPostgres(t, ctx)

	persister := storage.NewPostgresPersister(pool)
	bw := storage.NewBatchWriter(persister, storage.BatchWriterConfig{
		BatchSize:     1000,
		FlushInterval: 30 * time.Second,
	})

	const totalEvents = 1250
	now := time.Now().UTC()
	for i := 0; i < totalEvents; i++ {
		if err := bw.Add(ctx, domain.CDREvent{
			EventID:      fmt.Sprintf("pg-evt-%d", i),
			SubscriberID: "5321112233",
			DataUsedMB:   10,
			CellTowerID:  "IST-KADIKOY-01",
			Timestamp:    now,
		}); err != nil {
			t.Fatalf("BatchWriter.Add failed: %v", err)
		}
	}

	// Triggers final flush of remaining 250 records after 1000-record auto-flush.
	bw.Close()

	var count int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM cdr_events").Scan(&count); err != nil {
		t.Fatalf("failed to count cdr_events: %v", err)
	}
	if count != totalEvents {
		t.Fatalf("expected %d rows in cdr_events, got %d", totalEvents, count)
	}
}

func TestIntegration_EndToEndPipeline(t *testing.T) {
	ctx := context.Background()
	rdb := startRedis(t, ctx)
	pgPool := startPostgres(t, ctx)
	brokers := startKafka(t, ctx)

	const (
		cdrTopic   = "cdr-events"
		alertTopic = "quota-alerts"
		subID      = "5321112233"
	)
	createTopics(t, brokers[0], cdrTopic, alertTopic)

	// Seed subscriber with 100 MB initial quota.
	if err := rdb.Set(ctx, "quota:subscriber:"+subID, 100, 0).Err(); err != nil {
		t.Fatalf("failed to seed subscriber quota: %v", err)
	}

	// Build Gateway test server (RateLimitMiddleware + CDRHandler + Kafka Producer).
	luaBytes, err := os.ReadFile(filepath.Join("..", "scripts", "rate_limiter.lua"))
	if err != nil {
		t.Fatalf("failed to read rate_limiter.lua: %v", err)
	}
	limiter := ratelimit.NewLimiter(rdb, redis.NewScript(string(luaBytes)), 10, time.Second)
	cdrProducer := kafka.NewProducer(brokers, cdrTopic)
	defer cdrProducer.Close()

	r := chi.NewRouter()
	cdrHandler := api.NewCDRHandler(cdrProducer)
	r.With(api.RateLimitMiddleware(limiter)).Post("/api/v1/cdr", cdrHandler.IngestCDR)
	ts := httptest.NewServer(r)
	defer ts.Close()

	// Build Quota Engine pipeline (Consumer -> WorkerPool -> QuotaEngine -> BatchWriter).
	consumer := kafka.NewConsumer(brokers, cdrTopic, "it-quota-group")
	defer consumer.Close()
	alertProducer := kafka.NewAlertProducer(brokers, alertTopic)
	defer alertProducer.Close()

	engine := quota.NewEngine(quota.NewRedisQuotaStore(rdb), alertProducer)
	batchWriter := storage.NewBatchWriter(storage.NewPostgresPersister(pgPool), storage.BatchWriterConfig{
		BatchSize:     100,
		FlushInterval: 500 * time.Millisecond,
	})
	pool := worker.NewPool(4, 100)

	consumerCtx, cancelConsumer := context.WithCancel(ctx)
	pool.Start(ctx)

	consumerDone := make(chan struct{})
	go func() {
		defer close(consumerDone)
		for {
			msg, err := consumer.FetchMessage(consumerCtx)
			if err != nil {
				if errors.Is(err, context.Canceled) {
					return
				}
				continue
			}
			m := msg
			_ = pool.Submit(consumerCtx, func(jobCtx context.Context) {
				var ev domain.CDREvent
				if err := json.Unmarshal(m.Value, &ev); err != nil {
					return
				}
				if err := ev.Validate(); err != nil {
					return
				}
				if err := engine.ProcessCDR(jobCtx, ev); err != nil {
					t.Errorf("ProcessCDR error: %v", err)
					return
				}
				if err := batchWriter.Add(jobCtx, ev); err != nil {
					t.Errorf("BatchWriter.Add error: %v", err)
					return
				}
				_ = consumer.CommitMessages(jobCtx, m)
			})
		}
	}()

	// Send 3 sequential CDRs: 60 MB (100->40), 60 MB (40->-20, triggers 1 alert), 50 MB (-20->-70, no duplicate alert).
	payloads := []struct {
		id string
		mb int64
	}{
		{"e2e-1", 60},
		{"e2e-2", 60},
		{"e2e-3", 50},
	}

	for _, p := range payloads {
		body, _ := json.Marshal(map[string]any{
			"event_id":      p.id,
			"subscriber_id": subID,
			"data_used_mb":  p.mb,
			"cell_tower_id": "IST-KADIKOY-01",
		})
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/api/v1/cdr", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Subscriber-ID", subID)

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("HTTP POST %s failed: %v", p.id, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("expected HTTP 202 for %s, got %d", p.id, resp.StatusCode)
		}
		// Ensure strict arrival spacing across consumer poll for deterministic alert threshold crossing.
		time.Sleep(150 * time.Millisecond)
	}

	// Wait until Redis reflects all 3 deductions: 100 - 60 - 60 - 50 = -70.
	eventually(t, 20*time.Second, 100*time.Millisecond, func() bool {
		val, err := rdb.Get(ctx, "quota:subscriber:"+subID).Int64()
		return err == nil && val == -70
	}, "expected Redis balance to reach -70")

	// Graceful shutdown of pipeline -> guarantees final DB flush.
	cancelConsumer()
	<-consumerDone
	pool.Shutdown()
	batchWriter.Close()

	// Verify PostgreSQL persisted all 3 CDR events totaling 170 MB.
	var rowCount int
	var sumMB int64
	if err := pgPool.QueryRow(ctx,
		"SELECT COUNT(*), COALESCE(SUM(data_used_mb), 0) FROM cdr_events WHERE subscriber_id = $1", subID,
	).Scan(&rowCount, &sumMB); err != nil {
		t.Fatalf("postgres verification query failed: %v", err)
	}
	if rowCount != 3 || sumMB != 170 {
		t.Fatalf("expected 3 rows and 170 MB in postgres, got rows=%d sumMB=%d", rowCount, sumMB)
	}

	// Verify exactly 1 QUOTA_EXHAUSTED alert was published to quota-alerts.
	alertReader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:  brokers,
		Topic:    alertTopic,
		GroupID:  "it-alert-verifier",
		MinBytes: 1,
		MaxBytes: 10e6,
		MaxWait:  500 * time.Millisecond,
	})
	defer alertReader.Close()

	readCtx, cancelRead := context.WithTimeout(ctx, 10*time.Second)
	defer cancelRead()
	alertMsg, err := alertReader.ReadMessage(readCtx)
	if err != nil {
		t.Fatalf("expected 1 alert on quota-alerts topic, got error: %v", err)
	}
	var alert domain.QuotaAlert
	if err := json.Unmarshal(alertMsg.Value, &alert); err != nil {
		t.Fatalf("failed to unmarshal alert: %v", err)
	}
	if alert.SubscriberID != subID || alert.AlertType != domain.AlertTypeQuotaExhausted {
		t.Fatalf("unexpected alert payload: %+v", alert)
	}

	// Confirm no second duplicate alert exists.
	noDupCtx, cancelNoDup := context.WithTimeout(ctx, 1*time.Second)
	defer cancelNoDup()
	if dupMsg, err := alertReader.ReadMessage(noDupCtx); err == nil {
		t.Fatalf("expected no duplicate alert, but received extra message: %s", string(dupMsg.Value))
	}
}
