# Kafka Producer - Real-Time Event Generation System

## Описание

Полнофункциональный **Producer** для генерации событий просмотров страниц (Page View Events) с поддержкой:

- 3 режимов генерации (constant, burst, poisson)
- 3 режимов отправки (sync, async, batch)
- Повторение при ошибках с увеличивающимся разрывом
- Prometheus метрики для мониторинга
- HTTP API для управления в реальном времени
- Dead Letter Queue для ошибочных событий

А также **Consumer** для обработки событий с поддержкой:
- 3 режимов обработки (batch, time, hybrid)
- Гарантия доставки (at_least_once, exactly_once)
- Интеграция с ClickHouse для хранения данных

---


### Проверка работы

```bash
curl http://localhost:8080/api/status
```

---

## Основные функции

### Режимы генерации

```bash
# Равномерный поток 1-10 EPS
export PRODUCER_MODE=constant

# Пиковые нагрузки (burst 100-1000 события за 2 сек каждые 10 сек)
export PRODUCER_MODE=burst

# Реалистичное распределение (распределение Пуассона)
export PRODUCER_MODE=poisson
```

### Типы событий

- **Нормальные просмотры**: ViewDuration 10-600 сек (90%)
- **Броунсы**: ViewDuration < 5 сек (10%)
- **Ошибочные**: Некорректные данные (5%, идут в DLQ)

### Режимы отправки

```bash
curl post http://localhost:8080/api/mode \
  -H "Content-Type: application/json" \
  -d '{"mode": "sync"}'  # sync, async, batch
```

### Retry логика

Exponential backoff: `backoff = 2^attempt * retryBackoff`

```
Попытка 1: сразу
Попытка 2: 100ms
Попытка 3: 200ms
Попытка 4: 400ms
```

### Стратегии партиционирования

```bash
# По ключу (default) - Все события одной страницы в одной партиции
export PRODUCER_PARTITION_STRATEGY=key

# Round-robin - Равномерное распределение
export PRODUCER_PARTITION_STRATEGY=roundrobin

# Random - Случайное распределение
export PRODUCER_PARTITION_STRATEGY=random
```

---

## 🛠️ HTTP API

### Endpoints

| Метод | Endpoint | Описание |
|-------|----------|---------|
| GET | `/api/status` | Получить статус producer |
| POST | `/api/speed` | Изменить EPS (события в сек) |
| POST | `/api/mode` | Изменить режим отправки (sync/async/batch) |
| GET | `/api/health` | Healthcheck |
| GET | `/metrics` | Prometheus метрики |

### Примеры

```bash
# Получить статус
curl http://localhost:8080/api/status

# Изменить скорость на 100 EPS
curl -X POST http://localhost:8080/api/speed \
  -H "Content-Type: application/json" \
  -d '{"eps": 100}'

# Получить Prometheus метрики
curl http://localhost:8080/metrics | grep producer (consumer)
```

---

## 📊 Метрики

### Основные метрики

```
producer_messages_total{send_type="sync"}      - Синхронно отправленные
producer_messages_total{send_type="async"}     - Асинхронно отправленные
producer_messages_total{send_type="batch"}     - В батчах отправленные

producer_errors_total{error_type="..."}        - Ошибки по типам
producer_latency_ms{send_type="..."}           - Latency в ms
producer_retry_total{send_type="..."}          - Retry попытки
producer_batch_size                             - Размеры батчей

consumer_messages_total{status="success"}       - Успешных
consumer_errors_total{error_type="..."}         - Ошибок
consumer_batch_size                             - Размеры батчей
```

---

## Конфигурация

### Переменные окружения producer

```bash
# Kafka
KAFKA_BROKERS=localhost:9092           # Kafka brokers
KAFKA_TOPIC=page_views                 # Основной topic

# Producer
PRODUCER_MODE=constant                 # constant, burst, poisson
PRODUCER_EPS=10                        # Events per second (1-10000)
PRODUCER_BATCH_SIZE=100               # Размер батча
PRODUCER_BATCH_TIMEOUT=5s             # Timeout батча
PRODUCER_PARTITION_STRATEGY=key        # key, roundrobin, random
PRODUCER_RETRY_ATTEMPTS=3             # Попытки retry
PRODUCER_RETRY_BACKOFF=100ms          # Backoff между retry

# HTTP API
METRICS_PORT=8080                      # Port для HTTP server
METRICS_ENABLED=true                   # Enable metrics
```

### Переменные окружения consumer

```bash
# Consumer
CONSUMER_MODE=hybrid                 # batch, time, hybrid
CONSUMER_BATCH_SIZE=100             # События до flush
CONSUMER_FLUSH_INTERVAL=5s          # Время до flush
CONSUMER_DELIVERY_SEMANTICS=at_leats_once  # at_least_once, exactly_once

# Kafka
KAFKA_BROKERS=localhost:9092
KAFKA_TOPIC=page_views
KAFKA_GROUP_ID=page_views_consumer

# ClickHouse
CH_HOST=localhost
CH_PORT=9000
CH_DATABASE=default
CH_USER=default
CH_PASSWORD=
```
---

## Примеры использования Producer

### Пример 1: Базовая нагрузка

```bash
export PRODUCER_MODE=constant
export PRODUCER_EPS=10
go run . producer
```

**Результат**: 10 событий в сек, равномерный поток

### Пример 2: Пиковые нагрузки

```bash
export PRODUCER_MODE=burst
export PRODUCER_EPS=20
go run . producer
```

**Результат**: 
- Каждые 10 сек: 2-сек burst с ~200 событиями
- Между: ~2 события в сек

### Пример 3: Нагрузочный тест

```bash
export PRODUCER_MODE=poisson
export PRODUCER_EPS=1000
export PRODUCER_BATCH_SIZE=500
export PRODUCER_PARTITION_STRATEGY=roundrobin
go run . producer
```

**Результат**: ~1000 EPS

## Примеры c Consumer

### Пример 1: Максимальная throughput
```bash
export CONSUMER_MODE=batch
export CONSUMER_BATCH_SIZE=1000
go run . consumer
```

### Пример 2: Real-time с latency < 5 сек
```bash
export CONSUMER_MODE=time
export CONSUMER_FLUSH_INTERVAL=5s
go run . consumer
```

### Пример 3: Сбалансированный 
```bash
export CONSUMER_MODE=hybrid
export CONSUMER_BATCH_SIZE=100
export CONSUMER_FLUSH_INTERVAL=5s
go run . consumer
```