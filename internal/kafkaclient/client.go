package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	rand2 "math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"kafka-producer-consumer/internal/config"
	"kafka-producer-consumer/internal/metrics"
	"kafka-producer-consumer/pkg/event"

	"github.com/segmentio/kafka-go"
)

type SendCallback func(error)

// Producer для отправки событий в Kafka
type Producer struct {
	writer       *kafka.Writer
	cfg          *config.ProducerConfig
	partitionSeq uint64 // для round-robin стратегии
	batchBuffer  []*event.PageViewEvent
	batchMutex   sync.Mutex
	batchTimer   *time.Timer
	retryBackoff time.Duration
	maxRetries   int
}

func NewProducer(brokers []string, cfg *config.ProducerConfig) (*Producer, error) {
	// Main producer
	writer := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        cfg.Topic,
		Balancer:     &kafka.LeastBytes{},
		RequiredAcks: kafka.RequireAll, // Подтверждение от всех реплик для надежности
		Compression:  kafka.Snappy,
		MaxAttempts:  3,
	}

	p := &Producer{
		writer:       writer,
		cfg:          cfg,
		batchBuffer:  make([]*event.PageViewEvent, 0, cfg.BatchSize),
		retryBackoff: cfg.RetryBackoff,
		maxRetries:   cfg.RetryAttempts,
	}

	return p, nil
}

// getPartitionKey определяет ключ для партиционирования на основе стратегии
func (p *Producer) getPartitionKey(evt *event.PageViewEvent) []byte {
	switch p.cfg.PartitionStrategy {
	case "roundrobin":

		seq := atomic.AddUint64(&p.partitionSeq, 1)
		return []byte(fmt.Sprintf("partition_%d", seq%10))

	case "random":
		return []byte(fmt.Sprintf("partition_%d", rand.Intn(10)))

	case "key", "":
		return []byte(evt.PageID)

	default:
		return []byte(evt.PageID)
	}
}

// SendEventSync отправляет событие синхронно с retry
func (p *Producer) SendEventSync(_ string, evt *event.PageViewEvent) error {
	data, err := json.Marshal(evt)
	if err != nil {
		metrics.ProducerErrorsTotal.WithLabelValues("marshal").Inc()
		return err
	}
	if evt.ViewDuration == -999 {
		// Симуляция битого json
		rand2.Shuffle(len(data), func(i, j int) { data[i], data[j] = data[j], data[i] })
	}
	msg := kafka.Message{
		Key:   p.getPartitionKey(evt),
		Value: data,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	startTime := time.Now()
	var lastErr error

	// Попытка отправки с retry и экспоненциальным бэкоффом
	for attempt := 0; attempt < p.maxRetries; attempt++ {
		err = p.writer.WriteMessages(ctx, msg)
		if err == nil {
			latency := time.Since(startTime).Milliseconds()
			metrics.ProducerLatencyMs.WithLabelValues("sync").Observe(float64(latency))
			metrics.ProducerMessagesTotal.WithLabelValues("sync").Inc()
			return nil
		}

		lastErr = err
		if attempt < p.maxRetries-1 {
			backoff := time.Duration(math.Pow(2, float64(attempt))) * p.retryBackoff
			metrics.ProducerRetryTotal.WithLabelValues("sync").Inc()
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}

	metrics.ProducerErrorsTotal.WithLabelValues("send_sync").Inc()
	return fmt.Errorf("failed to send after %d retries: %w", p.maxRetries, lastErr)
}

// SendEventAsync отправляет событие асинхронно с retry и callback для обработки результата
func (p *Producer) SendEventAsync(_ string, evt *event.PageViewEvent, callback SendCallback) error {
	data, err := json.Marshal(evt)
	if err != nil {
		metrics.ProducerErrorsTotal.WithLabelValues("marshal").Inc()
		if callback != nil {
			callback(err)
		}
		return err
	}

	msg := kafka.Message{
		Key:   p.getPartitionKey(evt),
		Value: data,
	}

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		startTime := time.Now()
		var lastErr error

		// Попытка отправки с retry и экспоненциальным бэкоффом
		for attempt := 0; attempt < p.maxRetries; attempt++ {
			err := p.writer.WriteMessages(ctx, msg)
			if err == nil {
				latency := time.Since(startTime).Milliseconds()
				metrics.ProducerLatencyMs.WithLabelValues("async").Observe(float64(latency))
				metrics.ProducerMessagesTotal.WithLabelValues("async").Inc()
				if callback != nil {
					callback(nil)
				}
				return
			}

			lastErr = err
			if attempt < p.maxRetries-1 {
				backoff := time.Duration(math.Pow(2, float64(attempt))) * p.retryBackoff
				metrics.ProducerRetryTotal.WithLabelValues("async").Inc()
				select {
				case <-time.After(backoff):
				case <-ctx.Done():
					if callback != nil {
						callback(ctx.Err())
					}
					return
				}
			}
		}

		metrics.ProducerErrorsTotal.WithLabelValues("send_async").Inc()
		if callback != nil {
			callback(fmt.Errorf("failed to send after %d retries: %w", p.maxRetries, lastErr))
		}
	}()

	return nil
}

// SendEventBatch отправляет батч событий с retry и экспоненциальным бэкоффом
func (p *Producer) SendEventBatch(_ string, evts []*event.PageViewEvent) error {
	if len(evts) == 0 {
		return nil
	}

	messages := make([]kafka.Message, len(evts))
	for i, evt := range evts {
		data, err := json.Marshal(evt)
		if err != nil {
			metrics.ProducerErrorsTotal.WithLabelValues("marshal").Inc()
			continue
		}

		messages[i] = kafka.Message{
			Key:   p.getPartitionKey(evt),
			Value: data,
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	startTime := time.Now()
	var lastErr error

	// Попытка отправки с retry и экспоненциальным бэкоффом
	for attempt := 0; attempt < p.maxRetries; attempt++ {
		err := p.writer.WriteMessages(ctx, messages...)
		if err == nil {
			latency := time.Since(startTime).Milliseconds()
			metrics.ProducerLatencyMs.WithLabelValues("batch").Observe(float64(latency))
			metrics.ProducerMessagesTotal.WithLabelValues("batch").Add(float64(len(evts)))
			metrics.ProducerBatchSize.Observe(float64(len(evts)))
			return nil
		}

		lastErr = err
		if attempt < p.maxRetries-1 {
			backoff := time.Duration(math.Pow(2, float64(attempt))) * p.retryBackoff
			metrics.ProducerRetryTotal.WithLabelValues("batch").Inc()
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}

	metrics.ProducerErrorsTotal.WithLabelValues("send_batch").Inc()
	return fmt.Errorf("failed to send batch after %d retries: %w", p.maxRetries, lastErr)
}

// AddToBatchBuffer добавляет событие в буфер для батча и автоматически отправляет, если достигнут размер батча
func (p *Producer) AddToBatchBuffer(evt *event.PageViewEvent) {
	p.batchMutex.Lock()
	defer p.batchMutex.Unlock()

	p.batchBuffer = append(p.batchBuffer, evt)

	// Flush if batch size reached
	if len(p.batchBuffer) >= p.cfg.BatchSize {
		p.flushBatchLocked()
	}
}

func (p *Producer) flushBatchLocked() {
	if len(p.batchBuffer) == 0 {
		return
	}

	toSend := make([]*event.PageViewEvent, len(p.batchBuffer))
	copy(toSend, p.batchBuffer)
	p.batchBuffer = p.batchBuffer[:0]

	go func() {
		if err := p.SendEventBatch("", toSend); err != nil {
			fmt.Printf("[KAFKA] Error flushing batch: %v\n", err)
		}
	}()
}

// FlushBatchBuffer принудительно отправляет все события из буфера, если они есть
func (p *Producer) FlushBatchBuffer() error {
	p.batchMutex.Lock()
	defer p.batchMutex.Unlock()

	if len(p.batchBuffer) == 0 {
		return nil
	}

	toSend := make([]*event.PageViewEvent, len(p.batchBuffer))
	copy(toSend, p.batchBuffer)
	p.batchBuffer = p.batchBuffer[:0]

	return p.SendEventBatch("", toSend)
}

// SendEvent отправляет событие, используя асинхронный метод по умолчанию
func (p *Producer) SendEvent(_ string, evt *event.PageViewEvent) error {
	return p.SendEventAsync("", evt, nil)
}

// Close закрывает producer
func (p *Producer) Close() error {
	_ = p.writer.Close()
	return nil
}

// Consumer для чтения из Kafka
type Consumer struct {
	reader *kafka.Reader
}

// NewConsumer создает Kafka consumer
func NewConsumer(brokers []string, topic, groupID string, _ *config.ConsumerConfig) (*Consumer, error) {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        groupID,
		StartOffset:    kafka.LastOffset,
		MaxBytes:       10e6, // 10MB
		CommitInterval: time.Second,
	})

	return &Consumer{
		reader: reader,
	}, nil
}

// ReadMessage читает одно сообщение из Kafka
func (c *Consumer) ReadMessage(ctx context.Context) (kafka.Message, error) {
	return c.reader.ReadMessage(ctx)
}

// CommitMessages коммитит смещение (offset) для at-least-once семантики
func (c *Consumer) CommitMessages(ctx context.Context, msgs ...kafka.Message) error {
	return c.reader.CommitMessages(ctx, msgs...)
}

// Close закрывает consumer
func (c *Consumer) Close() error {
	return c.reader.Close()
}
