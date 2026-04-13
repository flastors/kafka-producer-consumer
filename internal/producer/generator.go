package producer

import (
	"fmt"
	"math/rand"
	"sync"
	"time"

	"kafka-producer-consumer/pkg/event"
)

// Generator генерирует события PageView с разными режимами нагрузки
type Generator struct {
	mu              sync.RWMutex
	mode            string // constant, burst, poisson
	baseEPS         float64
	regions         []string
	userAgents      []string
	lastBurstTime   time.Time
	burstInProgress bool
	lastPageIDCache string // For duplicates
	lastPageIDTime  time.Time
}

// NewGenerator создает генератор событий
func NewGenerator(mode string, baseEPS float64) *Generator {
	return &Generator{
		mode:    mode,
		baseEPS: baseEPS,
		regions: []string{"US", "EU", "APAC", "RU", "CN"},
		userAgents: []string{
			"Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
			"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15)",
			"Mozilla/5.0 (X11; Linux x86_64)",
		},
	}
}

// SetEPS устанавливает базовую скорость генерации событий (events per second)
func (g *Generator) SetEPS(eps float64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if eps > 0.1 && eps <= 10000 {
		g.baseEPS = eps
	}
}

// GetEPS возвращает текущую базовую скорость генерации событий
func (g *Generator) GetEPS() float64 {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.baseEPS
}

// Next генерирует следующее событие
func (g *Generator) Next(errorRate, bounceRate, duplicateRate float64) *event.PageViewEvent {

	// Проверяем на дубликат (1% случаев - повторное событие с тем же PageID)
	r := rand.Float64()

	var pageID string
	if r < duplicateRate && time.Since(g.lastPageIDTime) < 100*time.Millisecond {
		// Это дубликат - используем последний PageID
		pageID = g.lastPageIDCache
	} else {
		// Новое событие
		pageID = fmt.Sprintf("page_%d", rand.Intn(1000))
		g.lastPageIDCache = pageID
		g.lastPageIDTime = time.Now()
	}

	evt := &event.PageViewEvent{
		EventID:   g.generateEventID(),
		PageID:    pageID,
		UserID:    fmt.Sprintf("user_%d", rand.Intn(10000)),
		Timestamp: time.Now(),
		UserAgent: g.userAgents[rand.Intn(len(g.userAgents))],
		IPAddress: fmt.Sprintf("%d.%d.%d.%d", rand.Intn(256), rand.Intn(256), rand.Intn(256), rand.Intn(256)),
		Region:    g.regions[rand.Intn(len(g.regions))],
	}

	// Генерируем тип события на основе вероятностей
	eventType := rand.Float64()

	if eventType < bounceRate {
		// Bounce: длительность < 5 сек
		evt.IsBounce = true
		evt.ViewDuration = rand.Intn(5000) // 0-5000 ms
	} else if eventType < bounceRate+errorRate {
		// Ошибочное событие (5%)
		errorChoice := rand.Intn(3)
		switch errorChoice {
		case 0:
			// Пустой page_id
			evt.PageID = ""
		case 1:
			// Отрицательная длительность
			evt.ViewDuration = -rand.Intn(100)
		case 2:
			// Некорректный JSON будет обработан на уровне marshal
			evt.ViewDuration = -999
		}
	} else {
		// Нормальное событие: 10-600 секунд
		evt.ViewDuration = 10000 + rand.Intn(590000) // 10-600 сек в ms
	}

	return evt
}

// generateEventID генерирует уникальный ID события
func (g *Generator) generateEventID() string {
	return fmt.Sprintf("evt_%d_%d", time.Now().UnixNano(), rand.Intn(1000000))
}
