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
	"telco-stream/internal/quota"
	"telco-stream/internal/worker"

	"github.com/redis/go-redis/v9"
	kafkago "github.com/segmentio/kafka-go"
)

const (
	cdrTopic        = "cdr-events"
	alertTopic      = "quota-alerts"
	consumerGroupID = "quota-engine-group"
	redisAddr       = "localhost:6379"
	numWorkers      = 8
	queueSize       = 1000
	jobTimeout      = 5 * time.Second
	shutdownTimeout = 10 * time.Second
)

func main() {
	log.Println("Starting Quota Engine Service...")

	kafkaBrokers := []string{"localhost:9092"}

	// 1. Redis bağlantısı
	rdb := redis.NewClient(&redis.Options{
		Addr: redisAddr,
	})
	defer func() {
		if err := rdb.Close(); err != nil {
			log.Printf("failed to close redis client: %v", err)
		}
	}()

	// 2. Kafka Consumer (cdr-events) ve Alert Producer (quota-alerts)
	consumer := kafka.NewConsumer(kafkaBrokers, cdrTopic, consumerGroupID)
	defer func() {
		if err := consumer.Close(); err != nil {
			log.Printf("failed to close kafka consumer: %v", err)
		}
	}()

	alertProducer := kafka.NewAlertProducer(kafkaBrokers, alertTopic)
	defer func() {
		if err := alertProducer.Close(); err != nil {
			log.Printf("failed to close kafka alert producer: %v", err)
		}
	}()

	// 3. Quota Engine ve Worker Pool
	store := quota.NewRedisQuotaStore(rdb)
	engine := quota.NewEngine(store, alertProducer)

	pool := worker.NewPool(numWorkers, queueSize)

	// İki ayrı context kullanıyoruz:
	// - consumerCtx: Shutdown sinyali gelince yeni Kafka mesajı çekmeyi ANINDA durdurur.
	// - workerCtx:   Havuzda o an işlenen mevcut mesajların yarıda kesilmeden bitmesine izin verir.
	consumerCtx, cancelConsumer := context.WithCancel(context.Background())
	workerCtx, cancelWorkers := context.WithCancel(context.Background())
	defer cancelWorkers()

	pool.Start(workerCtx)
	log.Printf("Worker pool started (workers=%d, queue=%d)", numWorkers, queueSize)

	// 4. Kafka Consumer okuma döngüsü (ayrı goroutine)
	consumerDone := make(chan struct{})
	go func() {
		defer close(consumerDone)
		for {
			msg, err := consumer.FetchMessage(consumerCtx)
			if err != nil {
				if errors.Is(err, context.Canceled) {
					log.Println("Kafka consumer loop stopped due to shutdown.")
					return
				}
				log.Printf("failed to fetch message from kafka: %v", err)
				continue
			}

			// Her mesajı closure içine kopyalayarak Worker Pool'a teslim ediyoruz.
			// Kuyruk dolarsa Submit burada bloklanır ve Kafka'dan okuma yavaşlar (Backpressure).
			m := msg
			err = pool.Submit(consumerCtx, func(ctx context.Context) {
				handleMessage(ctx, consumer, engine, m)
			})
			if err != nil {
				if errors.Is(err, context.Canceled) {
					return
				}
				log.Printf("failed to submit job to worker pool: %v", err)
			}
		}
	}()

	// 5. Graceful Shutdown sinyali dinleme
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	<-quit
	log.Println("Shutdown signal received, stopping Quota Engine gracefully...")

	// Adım A: Önce yeni mesaj çekmeyi durdur ve consumer döngüsünün çıkmasını bekle.
	// Böylece pool.Shutdown() sonrasında hiçbir goroutine pool.Submit() çağıramaz.
	cancelConsumer()
	<-consumerDone

	// Adım B: Kuyrukta ve çalışan worker'lardaki işlerin bitmesini en fazla shutdownTimeout kadar bekle.
	poolDone := make(chan struct{})
	go func() {
		defer close(poolDone)
		pool.Shutdown()
	}()

	select {
	case <-poolDone:
		log.Println("All in-flight worker jobs completed cleanly.")
	case <-time.After(shutdownTimeout):
		log.Printf("Shutdown timeout (%s) exceeded, cancelling remaining workers...", shutdownTimeout)
		cancelWorkers()
		<-poolDone
	}

	log.Println("Quota Engine service stopped safely.")
}

func handleMessage(ctx context.Context, consumer kafka.Consumer, engine *quota.Engine, msg kafkago.Message) {
	jobCtx, cancel := context.WithTimeout(ctx, jobTimeout)
	defer cancel()

	var event domain.CDREvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		// Poison pill: Bozuk JSON tüketiciyi sonsuz döngüye sokmamalı, loglayıp commit ediyoruz.
		log.Printf("poison pill (invalid json) at partition=%d offset=%d: %v", msg.Partition, msg.Offset, err)
		commitOrLog(jobCtx, consumer, msg)
		return
	}

	if err := event.Validate(); err != nil {
		// Poison pill: İş kurallarına aykırı CDR, loglayıp commit ediyoruz.
		log.Printf("poison pill (validation failed) event_id=%s partition=%d offset=%d: %v", event.EventID, msg.Partition, msg.Offset, err)
		commitOrLog(jobCtx, consumer, msg)
		return
	}

	if err := engine.ProcessCDR(jobCtx, event); err != nil {
		// Geçici hata (Redis/Kafka erişim sorunu vb.): Offset'i COMMIT ETMİYORUZ (at-least-once).
		log.Printf("failed to process cdr event_id=%s subscriber=%s: %v", event.EventID, event.SubscriberID, err)
		return
	}

	commitOrLog(jobCtx, consumer, msg)
}

func commitOrLog(ctx context.Context, consumer kafka.Consumer, msg kafkago.Message) {
	if err := consumer.CommitMessages(ctx, msg); err != nil {
		log.Printf("failed to commit offset partition=%d offset=%d: %v", msg.Partition, msg.Offset, err)
	}
}
