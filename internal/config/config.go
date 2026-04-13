package config

import (
	"os"
	"strconv"
	"time"
)

// Config для producer и consumer
type Config struct {
	Kafka      KafkaConfig
	ClickHouse ClickHouseConfig
	Producer   ProducerConfig
	Consumer   ConsumerConfig
	Metrics    MetricsConfig
}

type KafkaConfig struct {
	Brokers  []string
	Topic    string
	DLQTopic string
	GroupID  string
}

type ClickHouseConfig struct {
	Host     string
	Port     int
	Database string
	User     string
	Password string
}

type ProducerConfig struct {
	Mode              string // constant, burst, poisson
	EventsPerSecond   float64
	BatchSize         int
	BatchTimeout      time.Duration
	RetryAttempts     int
	RetryBackoff      time.Duration
	PartitionStrategy string // key, roundrobin, random
	Topic             string
	DLQTopic          string
}

type ConsumerConfig struct {
	Mode              string // batch, time, hybrid
	BatchSize         int
	FlushInterval     time.Duration
	RetryAttempts     int
	RetryBackoff      time.Duration
	DeliverySemantics string // at-least-once, exactly-once
}

type MetricsConfig struct {
	Enabled bool
	Port    int
}

// LoadConfig загружает конфиг из переменных окружения
func LoadConfig() *Config {
	return &Config{
		Kafka: KafkaConfig{
			Brokers:  []string{getEnv("KAFKA_BROKERS", "localhost:9092")},
			Topic:    getEnv("KAFKA_TOPIC", "page_views"),
			DLQTopic: getEnv("KAFKA_DLQ_TOPIC", "page_views_dlq"),
			GroupID:  getEnv("KAFKA_GROUP_ID", "page_views_consumer"),
		},
		ClickHouse: ClickHouseConfig{
			Host:     getEnv("CH_HOST", "localhost"),
			Port:     getEnvInt("CH_PORT", 9000),
			Database: getEnv("CH_DATABASE", "default"),
			User:     getEnv("CH_USER", "default"),
			Password: getEnv("CH_PASSWORD", ""),
		},
		Producer: ProducerConfig{
			Mode:              getEnv("PRODUCER_MODE", "constant"),
			EventsPerSecond:   getEnvFloat("PRODUCER_EPS", 5),
			BatchSize:         getEnvInt("PRODUCER_BATCH_SIZE", 10),
			BatchTimeout:      getDurationEnv("PRODUCER_BATCH_TIMEOUT", 1*time.Second),
			RetryAttempts:     getEnvInt("PRODUCER_RETRY_ATTEMPTS", 3),
			RetryBackoff:      getDurationEnv("PRODUCER_RETRY_BACKOFF", 100*time.Millisecond),
			PartitionStrategy: getEnv("PRODUCER_PARTITION_STRATEGY", "key"),
			Topic:             getEnv("KAFKA_TOPIC", "page_views"),
			DLQTopic:          getEnv("KAFKA_DLQ_TOPIC", "page_views_dlq"),
		},
		Consumer: ConsumerConfig{
			Mode:              getEnv("CONSUMER_MODE", "hybrid"),
			BatchSize:         getEnvInt("CONSUMER_BATCH_SIZE", 100),
			FlushInterval:     getDurationEnv("CONSUMER_FLUSH_INTERVAL", 5*time.Second),
			RetryAttempts:     getEnvInt("CONSUMER_RETRY_ATTEMPTS", 3),
			RetryBackoff:      getDurationEnv("CONSUMER_RETRY_BACKOFF", 100*time.Millisecond),
			DeliverySemantics: getEnv("CONSUMER_DELIVERY_SEMANTICS", "at-least-once"), // at-least-once,  exactly-once
		},
		Metrics: MetricsConfig{
			Enabled: getEnvBool("METRICS_ENABLED", true),
			Port:    getEnvInt("METRICS_PORT", 8080),
		},
	}
}

func getEnv(key, defaultVal string) string {
	if value, exists := os.LookupEnv(key); exists {
		return value
	}
	return defaultVal
}

func getEnvInt(key string, defaultVal int) int {
	val := getEnv(key, "")
	if val == "" {
		return defaultVal
	}
	if intVal, err := strconv.Atoi(val); err == nil {
		return intVal
	}
	return defaultVal
}

func getEnvFloat(key string, defaultVal float64) float64 {
	val := getEnv(key, "")
	if val == "" {
		return defaultVal
	}
	if floatVal, err := strconv.ParseFloat(val, 64); err == nil {
		return floatVal
	}
	return defaultVal
}

func getEnvBool(key string, defaultVal bool) bool {
	val := getEnv(key, "")
	if val == "" {
		return defaultVal
	}
	return val == "true" || val == "1"
}

func getDurationEnv(key string, defaultVal time.Duration) time.Duration {
	val := getEnv(key, "")
	if val == "" {
		return defaultVal
	}
	if d, err := time.ParseDuration(val); err == nil {
		return d
	}
	return defaultVal
}
