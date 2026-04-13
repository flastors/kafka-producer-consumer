package producer

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"kafka-producer-consumer/internal/config"
	kc "kafka-producer-consumer/internal/kafkaclient"
	"kafka-producer-consumer/internal/metrics"
	prodgen "kafka-producer-consumer/internal/producer"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// ProducerState отслеживает динамические параметры генерации и отправки событий, которые могут изменяться через API
type ProducerState struct {
	mu            sync.RWMutex
	eps           float64
	sendMode      string
	eventFraction float64 // Для накопления остатка между тиками
}

var state = &ProducerState{eps: 5, sendMode: "async"}

// Run запускает producer, который генерирует события и отправляет их в Kafka, а также запускает HTTP сервер для управления и метрик
func Run() error {
	cfg := config.LoadConfig()

	fmt.Printf("[PRODUCER] Starting with mode=%s, eps=%g, batch_size=%d, partition_strategy=%s\n",
		cfg.Producer.Mode, cfg.Producer.EventsPerSecond, cfg.Producer.BatchSize, cfg.Producer.PartitionStrategy)

	// Инициализируем Kafka producer
	kafkaProducer, err := kc.NewProducer(cfg.Kafka.Brokers, &cfg.Producer)
	if err != nil {
		return fmt.Errorf("failed to create kafka producer: %w", err)
	}
	defer func() {
		_ = kafkaProducer.Close()
	}()

	// Инициализируем генератор событий
	gen := prodgen.NewGenerator(cfg.Producer.Mode, cfg.Producer.EventsPerSecond)
	state.eps = cfg.Producer.EventsPerSecond

	// Запускаем HTTP сервер для метрик и управления
	go startHTTPServer(cfg.Metrics.Port, gen)

	// Обработка сигналов завершения
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	fmt.Println("[PRODUCER] Started, press Ctrl+C to stop")
	fmt.Printf("[PRODUCER] HTTP server on http://localhost:%d\n", cfg.Metrics.Port)
	fmt.Printf("[PRODUCER] Metrics on http://localhost:%d/metrics\n", cfg.Metrics.Port)
	fmt.Printf("[PRODUCER] Control on http://localhost:%d/api\n", cfg.Metrics.Port)

	// Основной цикл генерации и отправки событий
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	batchTimer := time.NewTimer(cfg.Producer.BatchTimeout)
	defer batchTimer.Stop()

	// Для режима burst
	lastBurstTime := time.Now()
	burstInProgress := false

	for {
		select {
		case <-ctx.Done():
			fmt.Println("[PRODUCER] Shutdown signal received, flushing batch...")
			if err := kafkaProducer.FlushBatchBuffer(); err != nil {
				fmt.Printf("[PRODUCER] Error flushing batch on shutdown: %v\n", err)
			}
			return nil

		case <-ticker.C:
			// Читаем текущую скорость и режим
			state.mu.RLock()
			baseEPS := state.eps
			currentMode := state.sendMode
			generationMode := cfg.Producer.Mode
			state.mu.RUnlock()

			// Определяем эффективный EPS в зависимости от режима генерации
			currentEPS := baseEPS
			if generationMode == "burst" {
				now := time.Now()
				if !burstInProgress && now.Sub(lastBurstTime).Seconds() > 10 {
					// Начинаем burst период (10x ускорение)
					lastBurstTime = now
					burstInProgress = true
					currentEPS = baseEPS * 10
				} else if burstInProgress && now.Sub(lastBurstTime).Seconds() > 2 {
					// Заканчиваем burst период
					burstInProgress = false
					currentEPS = baseEPS / 10 // Замедляемся в 10 раз
				} else if burstInProgress {
					currentEPS = baseEPS * 10 // Продолжаем burst
				} else {
					currentEPS = baseEPS / 10
				}
			}

			// Точный расчет событий за 100мс интервал с накоплением остатка
			// EPS / 10 = события за 100мс
			eventsPerInterval := currentEPS / 10.0

			state.mu.Lock()
			state.eventFraction += eventsPerInterval
			wholeEvents := math.Floor(state.eventFraction)
			state.eventFraction -= wholeEvents
			eventsToGen := int(wholeEvents)
			state.mu.Unlock()

			// Генерируем события с текущей частотой
			for i := 0; i < eventsToGen; i++ {
				evt := gen.Next(0.05, 0.10, 0.01)

				switch currentMode {
				case "sync":
					// Синхронная отправка (блокирует до отправки)
					if err := kafkaProducer.SendEventSync(cfg.Kafka.Topic, evt); err != nil {
						fmt.Printf("[PRODUCER] Sync send error: %v\n", err)
						metrics.ProducerErrorsTotal.WithLabelValues("sync_send").Inc()
					} else {
						metrics.ProducerMessagesTotal.WithLabelValues("sync").Inc()
					}

				case "async":
					// Асинхронная отправка с callback
					callback := func(err error) {
						if err != nil {
							fmt.Printf("[PRODUCER] Async callback error: %v\n", err)
							metrics.ProducerErrorsTotal.WithLabelValues("async_callback").Inc()
						} else {
							metrics.ProducerMessagesTotal.WithLabelValues("async").Inc()
						}
					}
					if err := kafkaProducer.SendEventAsync(cfg.Kafka.Topic, evt, callback); err != nil {
						fmt.Printf("[PRODUCER] Async send init error: %v\n", err)
						metrics.ProducerErrorsTotal.WithLabelValues("async_init").Inc()
					}

				case "batch":
					// Batch отправка - добавляем в буфер
					kafkaProducer.AddToBatchBuffer(evt)
					metrics.ProducerMessagesTotal.WithLabelValues("batch").Inc()
				}
			}

			if eventsToGen > 0 {
				fmt.Printf("[PRODUCER] Generated %d events in this interval (EPS: %g)\n", eventsToGen, currentEPS)
			}

		case <-batchTimer.C:
			// Периодический flush буфера по таймеру
			if err := kafkaProducer.FlushBatchBuffer(); err != nil {
				fmt.Printf("[PRODUCER] Error flushing batch: %v\n", err)
				metrics.ProducerErrorsTotal.WithLabelValues("batch_flush").Inc()
			}
			batchTimer.Reset(cfg.Producer.BatchTimeout)
		}
	}
}

// HTTP handlers

type SpeedRequest struct {
	EPS float64 `json:"eps"`
}

type StatusResponse struct {
	CurrentEPS        float64 `json:"current_eps"`
	CurrentSendMode   string  `json:"current_send_mode"`
	GenerationMode    string  `json:"generation_mode"`
	PartitionStrategy string  `json:"partition_strategy"`
	BatchSize         int     `json:"batch_size"`
	BatchTimeout      string  `json:"batch_timeout"`
	RetryAttempts     int     `json:"retry_attempts"`
	RetryBackoff      string  `json:"retry_backoff"`
	Status            string  `json:"status"`
	UptimeSeconds     int64   `json:"uptime_seconds"`
	Timestamp         string  `json:"timestamp"`
}

var startTime = time.Now()

func handleSetSpeed(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req SpeedRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, fmt.Sprintf("Invalid request: %v", err), http.StatusBadRequest)
		return
	}

	if req.EPS < 0.1 || req.EPS > 10000 {
		http.Error(w, "EPS must be between 0.1 and 10000", http.StatusBadRequest)
		return
	}

	state.mu.Lock()
	state.eps = req.EPS
	state.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(map[string]interface{}{
		"status":    "ok",
		"new_eps":   req.EPS,
		"timestamp": time.Now().Format(time.RFC3339),
	}); err != nil {
		fmt.Printf("[HTTP] Error encoding response: %v\n", err)
	}

	fmt.Printf("[PRODUCER] Speed changed to %g EPS\n", req.EPS)
}

func handleModeChange(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		Mode string `json:"mode"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, fmt.Sprintf("Invalid request: %v", err), http.StatusBadRequest)
		return
	}

	validModes := map[string]bool{"async": true, "batch": true, "sync": true}
	if !validModes[req.Mode] {
		http.Error(w, "Invalid mode. Valid modes are: async, batch, sync", http.StatusBadRequest)
		return
	}

	state.mu.Lock()
	state.sendMode = req.Mode
	state.mu.Unlock()

	fmt.Printf("[PRODUCER] Send mode changed to: %s\n", req.Mode)

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(map[string]interface{}{
		"status":    "ok",
		"new_mode":  req.Mode,
		"timestamp": time.Now().Format(time.RFC3339),
	}); err != nil {
		fmt.Printf("[HTTP] Error encoding response: %v\n", err)
	}
}

func handleStatus(w http.ResponseWriter, _ *http.Request) {
	cfg := config.LoadConfig()

	state.mu.RLock()
	currentEPS := state.eps
	currentMode := state.sendMode
	state.mu.RUnlock()

	resp := StatusResponse{
		CurrentEPS:        currentEPS,
		CurrentSendMode:   currentMode,
		GenerationMode:    cfg.Producer.Mode,
		PartitionStrategy: cfg.Producer.PartitionStrategy,
		BatchSize:         cfg.Producer.BatchSize,
		BatchTimeout:      cfg.Producer.BatchTimeout.String(),
		RetryAttempts:     cfg.Producer.RetryAttempts,
		RetryBackoff:      cfg.Producer.RetryBackoff.String(),
		Status:            "running",
		UptimeSeconds:     int64(time.Since(startTime).Seconds()),
		Timestamp:         time.Now().Format(time.RFC3339),
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		fmt.Printf("[HTTP] Error encoding response: %v\n", err)
	}
}

func handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(map[string]string{"status": "healthy"}); err != nil {
		fmt.Printf("[HTTP] Error encoding response: %v\n", err)
	}
}

func handleHelp(w http.ResponseWriter, _ *http.Request) {
	help := `
Producer API Endpoints:

GET  /api/status         - Get producer status
POST /api/speed          - Change generation speed
POST /api/mode           - Change send mode (sync, async, batch)
GET  /api/health         - Health check
GET  /metrics            - Prometheus metrics

Examples:

# Get status
curl http://localhost:8080/api/status

# Change speed to 100 EPS
curl -X POST http://localhost:8080/api/speed \
  -H "Content-Type: application/json" \
  -d '{"eps": 100}'

# Change speed to 0.1 EPS (1 event per 10 seconds)
curl -X POST http://localhost:8080/api/speed \
  -H "Content-Type: application/json" \
  -d '{"eps": 0.1}'

# Change send mode
curl -X POST http://localhost:8080/api/mode \
  -H "Content-Type: application/json" \
  -d '{"mode": "sync"}'

# Get metrics
curl http://localhost:8080/metrics
`
	w.Header().Set("Content-Type", "text/plain")
	if _, err := fmt.Fprint(w, help); err != nil {
		fmt.Printf("[HTTP] Error writing response: %v\n", err)
	}
}

// startHTTPServer запускает HTTP сервер для Prometheus метрик и управления
func startHTTPServer(port int, _ *prodgen.Generator) {
	mux := http.NewServeMux()

	// Prometheus metrics
	mux.Handle("/metrics", promhttp.Handler())

	// API endpoints
	mux.HandleFunc("/api/status", handleStatus)
	mux.HandleFunc("/api/speed", handleSetSpeed)
	mux.HandleFunc("/api/mode", handleModeChange)
	mux.HandleFunc("/api/health", handleHealth)
	mux.HandleFunc("/", handleHelp)

	addr := fmt.Sprintf(":%d", port)
	server := &http.Server{
		Addr:    addr,
		Handler: mux,
	}

	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		fmt.Printf("[HTTP] Server error: %v\n", err)
	}
}
