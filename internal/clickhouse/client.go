package clickhouse

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"

	"kafka-producer-consumer/internal/config"
	"kafka-producer-consumer/internal/metrics"
	"kafka-producer-consumer/pkg/event"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/segmentio/kafka-go"
)

func boolToUint8(b bool) uint8 {
	if b {
		return 1
	}
	return 0
}

// parseIPToIPv6 конвертирует IPv4/IPv6 строку в IPv6
func parseIPToIPv6(ipStr string) net.IP {
	if ipStr == "" {
		// Возвращаем IPv6 loopback по умолчанию
		return net.ParseIP("::1")
	}
	ip := net.ParseIP(ipStr)
	if ip == nil {
		return net.ParseIP("::1")
	}
	// Если это IPv4, конвертируем в IPv4-mapped IPv6
	if ip.To4() != nil {
		return ip.To4().To16()
	}
	return ip.To16()
}

type Client struct {
	conn clickhouse.Conn
	cfg  *config.ClickHouseConfig
	mu   sync.Mutex
}

// NewClient создает подключение к ClickHouse
func NewClient(cfg *config.ClickHouseConfig) (*Client, error) {
	addr := fmt.Sprintf("%s:%d", cfg.Host, cfg.Port)

	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{addr},
		Auth: clickhouse.Auth{
			Username: cfg.User,
			Password: cfg.Password,
			Database: cfg.Database,
		},
	})
	if err != nil {
		return nil, err
	}

	if err := conn.Ping(context.Background()); err != nil {
		_ = conn.Close()
		return nil, err
	}

	return &Client{
		conn: conn,
		cfg:  cfg,
	}, nil
}

// InsertEvents вставляет события в raw таблицу
func (c *Client) InsertEvents(ctx context.Context, events []*event.PageViewEvent) error {
	if len(events) == 0 {
		return nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	start := time.Now()

	batch, err := c.conn.PrepareBatch(ctx, fmt.Sprintf(
		"INSERT INTO %s.page_views_raw (event_time, page_id, user_id, duration_ms, user_agent, ip_address, region, is_bounce) VALUES",
		c.cfg.Database))
	if err != nil {
		metrics.ClickHouseInsertTotal.WithLabelValues("page_views_raw", "error").Inc()
		return err
	}

	for _, evt := range events {
		if err := batch.Append(
			evt.Timestamp,
			evt.PageID,
			evt.UserID,
			evt.ViewDuration,
			evt.UserAgent,
			parseIPToIPv6(evt.IPAddress),
			evt.Region,
			boolToUint8(evt.IsBounce),
		); err != nil {
			metrics.ClickHouseInsertTotal.WithLabelValues("page_views_raw", "error").Inc()
			return err
		}
	}

	if err := batch.Send(); err != nil {
		metrics.ClickHouseInsertTotal.WithLabelValues("page_views_raw", "error").Inc()
		return err
	}

	elapsed := time.Since(start).Milliseconds()
	metrics.ClickHouseInsertTotal.WithLabelValues("page_views_raw", "success").Inc()
	metrics.ClickHouseInsertDurationMs.WithLabelValues("page_views_raw").Observe(float64(elapsed))

	return nil
}

// InsertErrorEventsExt вставляет ошибочные события с kafka metadata (offset, partition)
func (c *Client) InsertErrorEventsExt(ctx context.Context, events []*event.PageViewEvent, msgs []kafka.Message) error {
	if len(events) == 0 {
		return nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	start := time.Now()

	batch, err := c.conn.PrepareBatch(ctx, fmt.Sprintf(
		"INSERT INTO %s.processing_errors (error_time, raw_message, error_reason, kafka_offset, kafka_partition) VALUES",
		c.cfg.Database))
	if err != nil {
		metrics.ClickHouseInsertTotal.WithLabelValues("processing_errors", "error").Inc()
		return err
	}

	for i, evt := range events {
		offset := int64(-1)
		partition := int32(-1)

		// Если передали kafka messages, используем их metadata
		if i < len(msgs) {
			offset = msgs[i].Offset
			partition = int32(msgs[i].Partition)
		}

		if err := batch.Append(
			time.Now(),
			evt.ErrorMsg,
			"validation_error",
			offset,
			partition,
		); err != nil {
			metrics.ClickHouseInsertTotal.WithLabelValues("processing_errors", "error").Inc()
			return err
		}
	}

	if err := batch.Send(); err != nil {
		metrics.ClickHouseInsertTotal.WithLabelValues("processing_errors", "error").Inc()
		return err
	}

	elapsed := time.Since(start).Milliseconds()
	metrics.ClickHouseInsertTotal.WithLabelValues("processing_errors", "success").Inc()
	metrics.ClickHouseInsertDurationMs.WithLabelValues("processing_errors").Observe(float64(elapsed))

	return nil
}

// Close закрывает соединение
func (c *Client) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}
