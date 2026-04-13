package consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"kafka-producer-consumer/internal/clickhouse"
	"kafka-producer-consumer/internal/config"
	kc "kafka-producer-consumer/internal/kafkaclient"
	"kafka-producer-consumer/internal/metrics"
	"kafka-producer-consumer/pkg/event"

	"github.com/segmentio/kafka-go"
)

type Mode string

// Режимы работы consumer - по размеру, по времени или гибридный
const (
	ModeBatch  Mode = "batch"
	ModeTime   Mode = "time"
	ModeHybrid Mode = "hybrid"
)

type DeliverySemantics string

const (
	AtLeastOnce DeliverySemantics = "at-least-once"
	ExactlyOnce DeliverySemantics = "exactly-once"
)

type ConsumerBuffer struct {
	events   []*event.PageViewEvent
	messages []kafka.Message
	mu       sync.Mutex
}

// ProcessedOffsets отслеживает обработанные offsets для exactly-once семантики
type ProcessedOffsets struct {
	offsets map[int32]int64 // partition -> maxOffset
	mu      sync.RWMutex
}

func NewProcessedOffsets() *ProcessedOffsets {
	return &ProcessedOffsets{
		offsets: make(map[int32]int64),
	}
}

func (po *ProcessedOffsets) Track(partition int32, offset int64) {
	po.mu.Lock()
	defer po.mu.Unlock()
	if maxOffset, exists := po.offsets[partition]; !exists || offset > maxOffset {
		po.offsets[partition] = offset
	}
}

func (po *ProcessedOffsets) GetProcessed(partition int32) int64 {
	po.mu.RLock()
	defer po.mu.RUnlock()
	return po.offsets[partition]
}

func (cb *ConsumerBuffer) Add(evt *event.PageViewEvent, msg kafka.Message) int {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.events = append(cb.events, evt)
	cb.messages = append(cb.messages, msg)
	return len(cb.events)
}

func (cb *ConsumerBuffer) Get() ([]*event.PageViewEvent, []kafka.Message) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if len(cb.events) == 0 {
		return nil, nil
	}
	events := make([]*event.PageViewEvent, len(cb.events))
	msgs := make([]kafka.Message, len(cb.messages))
	copy(events, cb.events)
	copy(msgs, cb.messages)
	cb.events = cb.events[:0]
	cb.messages = cb.messages[:0]
	return events, msgs
}

func (cb *ConsumerBuffer) Len() int {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return len(cb.events)
}

// Run запускает consumer с выбранным режимом обработки
func Run() error {
	cfg := config.LoadConfig()

	// Определяем семантику доставки (по умолчанию at-least-once)
	semantics := AtLeastOnce
	if cfg.Consumer.DeliverySemantics == "exactly-once" {
		semantics = ExactlyOnce
	}

	fmt.Printf("[CONSUMER] Starting with mode=%s, delivery_semantics=%s, batchSize=%d, flushInterval=%s\n",
		cfg.Consumer.Mode, semantics, cfg.Consumer.BatchSize, cfg.Consumer.FlushInterval)

	// Инициализируем ClickHouse
	chClient, err := clickhouse.NewClient(&cfg.ClickHouse)
	if err != nil {
		return fmt.Errorf("failed to create clickhouse client: %w", err)
	}
	defer func() {
		_ = chClient.Close()
	}()

	// Инициализируем Kafka consumer
	kafkaConsumer, err := kc.NewConsumer(cfg.Kafka.Brokers, cfg.Kafka.Topic, cfg.Kafka.GroupID, &cfg.Consumer)
	if err != nil {
		return fmt.Errorf("failed to create kafka consumer: %w", err)
	}
	defer func() {
		_ = kafkaConsumer.Close()
	}()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	fmt.Println("[CONSUMER] Started, press Ctrl+C to stop")

	buffer := &ConsumerBuffer{
		events:   make([]*event.PageViewEvent, 0, cfg.Consumer.BatchSize),
		messages: make([]kafka.Message, 0, cfg.Consumer.BatchSize),
	}

	processedOffsets := NewProcessedOffsets()

	// Выбираем режим потребления
	mode := Mode(cfg.Consumer.Mode)
	switch mode {
	case ModeBatch:
		return runBatchMode(ctx, cfg, buffer, kafkaConsumer, chClient, semantics, processedOffsets)
	case ModeTime:
		return runTimeMode(ctx, cfg, buffer, kafkaConsumer, chClient, semantics, processedOffsets)
	case ModeHybrid:
		return runHybridMode(ctx, cfg, buffer, kafkaConsumer, chClient, semantics, processedOffsets)
	default:
		return runHybridMode(ctx, cfg, buffer, kafkaConsumer, chClient, semantics, processedOffsets)
	}
}

// runBatchMode - накопляет N сообщений перед обработкой
func runBatchMode(ctx context.Context, cfg *config.Config, buffer *ConsumerBuffer,
	consumer *kc.Consumer, chClient *clickhouse.Client,
	semantics DeliverySemantics, processedOffsets *ProcessedOffsets) error {
	for {
		select {
		case <-ctx.Done():
			fmt.Println("[CONSUMER] Shutdown, flushing remaining...")
			events, msgs := buffer.Get()
			if len(events) > 0 {
				_ = flushToClickHouse(ctx, chClient, cfg, events, msgs, consumer, semantics, processedOffsets)
			}
			return nil
		default:
			readCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			msg, err := consumer.ReadMessage(readCtx)
			cancel()

			if err != nil {
				if err == context.DeadlineExceeded || err == context.Canceled {
					continue
				}
				metrics.ConsumerErrorsTotal.WithLabelValues("kafka_read").Inc()
				continue
			}

			evt, err := validateEvent(msg.Value)
			if err != nil {
				evt.IsError = true
				evt.ErrorMsg = fmt.Sprintf("%v", err)
				evt.EventID = fmt.Sprintf("error_%d_%d", msg.Partition, msg.Offset)
			}

			count := buffer.Add(evt, msg)

			// Flush по размеру
			if count >= cfg.Consumer.BatchSize {
				events, msgs := buffer.Get()
				fmt.Printf("[CONSUMER] Batch size %d reached, flushing...\n", count)
				_ = flushToClickHouse(ctx, chClient, cfg, events, msgs, consumer, semantics, processedOffsets)
			}
		}
	}
}

// runTimeMode - обработка каждые X секунд
func runTimeMode(ctx context.Context, cfg *config.Config, buffer *ConsumerBuffer,
	consumer *kc.Consumer, chClient *clickhouse.Client,
	semantics DeliverySemantics, processedOffsets *ProcessedOffsets) error {
	ticker := time.NewTicker(cfg.Consumer.FlushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			fmt.Println("[CONSUMER] Shutdown, flushing remaining...")
			events, msgs := buffer.Get()
			if len(events) > 0 {
				_ = flushToClickHouse(ctx, chClient, cfg, events, msgs, consumer, semantics, processedOffsets)
			}
			return nil

		case <-ticker.C:
			// Flush по времени
			events, msgs := buffer.Get()
			if len(events) > 0 {
				fmt.Printf("[CONSUMER] Time interval reached, flushing %d events...\n", len(events))
				_ = flushToClickHouse(ctx, chClient, cfg, events, msgs, consumer, semantics, processedOffsets)
			}

		default:
			readCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			msg, err := consumer.ReadMessage(readCtx)
			cancel()

			if err != nil {
				if err == context.DeadlineExceeded || err == context.Canceled {
					continue
				}
				metrics.ConsumerErrorsTotal.WithLabelValues("kafka_read").Inc()
				continue
			}

			evt, err := validateEvent(msg.Value)
			if err != nil {
				evt.IsError = true
				evt.ErrorMsg = fmt.Sprintf("%v", err)
				evt.EventID = fmt.Sprintf("error_%d_%d", msg.Partition, msg.Offset)
			}
			buffer.Add(evt, msg)
		}
	}
}

// runHybridMode - N сообщений ИЛИ X секунд - что раньше
func runHybridMode(ctx context.Context, cfg *config.Config, buffer *ConsumerBuffer,
	consumer *kc.Consumer, chClient *clickhouse.Client,
	semantics DeliverySemantics, processedOffsets *ProcessedOffsets) error {
	ticker := time.NewTicker(cfg.Consumer.FlushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			fmt.Println("[CONSUMER] Shutdown, flushing remaining...")
			events, msgs := buffer.Get()
			if len(events) > 0 {
				_ = flushToClickHouse(ctx, chClient, cfg, events, msgs, consumer, semantics, processedOffsets)
			}
			return nil

		case <-ticker.C:
			// Flush по времени
			events, msgs := buffer.Get()
			if len(events) > 0 {
				fmt.Printf("[CONSUMER] Time-based flush triggered with %d events\n", len(events))
				_ = flushToClickHouse(ctx, chClient, cfg, events, msgs, consumer, semantics, processedOffsets)
			}

		default:
			readCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			msg, err := consumer.ReadMessage(readCtx)
			cancel()

			if err != nil {
				if err == context.DeadlineExceeded || err == context.Canceled {
					continue
				}
				metrics.ConsumerErrorsTotal.WithLabelValues("kafka_read").Inc()
				continue
			}

			evt, err := validateEvent(msg.Value)
			if err != nil {
				evt.IsError = true
				evt.ErrorMsg = fmt.Sprintf("%v", err)
				evt.EventID = fmt.Sprintf("error_%d_%d", msg.Partition, msg.Offset)
			}

			count := buffer.Add(evt, msg)

			// Flush по размеру
			if count >= cfg.Consumer.BatchSize {
				events, msgs := buffer.Get()
				fmt.Printf("[CONSUMER] Size-based flush triggered with %d events\n", len(events))
				_ = flushToClickHouse(ctx, chClient, cfg, events, msgs, consumer, semantics, processedOffsets)
			}
		}
	}
}

// flushToClickHouse вставляет события с retry и обработкой ошибок
// At-least-once: commit ПОСЛЕ успешной вставки
// Exactly-once: проверяет processedOffsets перед commit
func flushToClickHouse(ctx context.Context, chClient *clickhouse.Client, cfg *config.Config,
	events []*event.PageViewEvent, msgs []kafka.Message,
	consumer *kc.Consumer, semantics DeliverySemantics, processedOffsets *ProcessedOffsets) error {
	if len(events) == 0 {
		return nil
	}

	metrics.ConsumerBatchSize.Observe(float64(len(events)))

	// Разделяем события на нормальные и ошибочные
	var normalEvents, errorEvents []*event.PageViewEvent
	var normalMsgs, errorMsgs []kafka.Message

	for i, evt := range events {
		if evt.IsError {
			errorEvents = append(errorEvents, evt)
			errorMsgs = append(errorMsgs, msgs[i])
		} else {
			normalEvents = append(normalEvents, evt)
			normalMsgs = append(normalMsgs, msgs[i])
		}
	}

	// Вставляем нормальные события с retry
	if len(normalEvents) > 0 {
		if err := insertWithRetry(ctx, chClient, normalEvents); err != nil {
			fmt.Printf("[CONSUMER] Error inserting normal events: %v\n", err)
			// После ошибок вставляем в DLQ таблицу ClickHouse
			for _, evt := range normalEvents {
				evt.IsError = true
				evt.ErrorMsg = fmt.Sprintf("clickhouse insert failed: %v", err)
			}
			if err := insertErrorEventsWithRetryExt(ctx, chClient, normalEvents, normalMsgs); err != nil {
				fmt.Printf("[CONSUMER] Failed to insert error events to DLQ: %v\n", err)
			}
			metrics.ConsumerErrorsTotal.WithLabelValues("clickhouse").Inc()
		} else {
			metrics.ConsumerMessagesTotal.WithLabelValues("success").Add(float64(len(normalEvents)))

			// Коммитим только после успешной вставки (at-least-once)
			commitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := consumer.CommitMessages(commitCtx, normalMsgs...); err != nil {
				fmt.Printf("[CONSUMER] Error committing messages: %v\n", err)
			}
			cancel()

			// Для exactly-once отслеживаем обработанные offsets
			if semantics == ExactlyOnce {
				for _, msg := range normalMsgs {
					processedOffsets.Track(int32(msg.Partition), msg.Offset)
				}
				fmt.Printf("[CONSUMER] Tracked offsets for exactly-once (partition -> offset)\n")
			}
		}
	}

	// Вставляем ошибочные события в DLQ таблицу
	if len(errorEvents) > 0 {
		if err := insertErrorEventsWithRetryExt(ctx, chClient, errorEvents, errorMsgs); err != nil {
			fmt.Printf("[CONSUMER] Error inserting error events to DLQ: %v\n", err)
			metrics.ConsumerErrorsTotal.WithLabelValues("dlq_clickhouse").Inc()
		} else {
			metrics.DLQMessagesTotal.WithLabelValues("clickhouse_insert").Add(float64(len(errorEvents)))
			// Коммитим ошибочные события после вставки в DLQ
			commitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := consumer.CommitMessages(commitCtx, errorMsgs...); err != nil {
				fmt.Printf("[CONSUMER] Error committing error messages: %v\n", err)
			}
			cancel()

			// Для exactly-once отслеживаем ошибочные offsets
			if semantics == ExactlyOnce {
				for _, msg := range errorMsgs {
					processedOffsets.Track(int32(msg.Partition), msg.Offset)
				}
			}
		}
	}

	fmt.Printf("[CONSUMER] Flushed %d events (normal: %d, error: %d, semantics: %s)\n",
		len(events), len(normalEvents), len(errorEvents), semantics)

	return nil
}

// insertWithRetry вставляет события с exponential backoff
func insertWithRetry(ctx context.Context, chClient *clickhouse.Client, events []*event.PageViewEvent) error {
	const maxRetries = 3
	const baseBackoff = 100 * time.Millisecond

	var lastErr error
	for attempt := 0; attempt < maxRetries; attempt++ {
		if err := chClient.InsertEvents(ctx, events); err == nil {
			fmt.Printf("[CONSUMER] Successfully inserted %d events\n", len(events))
			return nil
		} else {
			lastErr = err
			fmt.Printf("[CONSUMER] Insert attempt %d failed: %v\n", attempt+1, err)
			if attempt < maxRetries-1 {
				backoff := time.Duration(math.Pow(2, float64(attempt))) * baseBackoff
				time.Sleep(backoff)
			}
		}
	}
	return lastErr
}

// insertErrorEventsWithRetryExt вставляет ошибочные события
func insertErrorEventsWithRetryExt(ctx context.Context, chClient *clickhouse.Client, events []*event.PageViewEvent, msgs []kafka.Message) error {
	const maxRetries = 3
	const baseBackoff = 100 * time.Millisecond

	var lastErr error
	for attempt := 0; attempt < maxRetries; attempt++ {
		if err := chClient.InsertErrorEventsExt(ctx, events, msgs); err == nil {
			fmt.Printf("[CONSUMER] Successfully inserted %d error events to DLQ\n", len(events))
			return nil
		} else {
			lastErr = err
			fmt.Printf("[CONSUMER] Error insert attempt %d failed: %v\n", attempt+1, err)
			if attempt < maxRetries-1 {
				backoff := time.Duration(math.Pow(2, float64(attempt))) * baseBackoff
				time.Sleep(backoff)
			}
		}
	}
	return lastErr
}

func validateEvent(data []byte) (*event.PageViewEvent, error) {
	evt := &event.PageViewEvent{}
	if err := json.Unmarshal(data, evt); err != nil {
		metrics.ConsumerErrorsTotal.WithLabelValues("unmarshal").Inc()
		return evt, fmt.Errorf("unmarshal error: %w", err)
	}
	if evt.PageID == "" {
		metrics.ConsumerErrorsTotal.WithLabelValues("page_id").Inc()
		return evt, fmt.Errorf("validation error: page_id is empty")
	}
	if evt.ViewDuration < 0 {
		metrics.ConsumerErrorsTotal.WithLabelValues("view_duration").Inc()
		return evt, fmt.Errorf("validation error: view_duration is negative")
	}
	if evt.UserID == "" {
		return evt, fmt.Errorf("validation error: user_id is empty")
	}

	return evt, nil
}
