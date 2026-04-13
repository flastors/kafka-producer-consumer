-- 1. Сырые данные
CREATE TABLE page_views_raw
(
    event_date    Date DEFAULT today(),
    event_time    DateTime64(3, 'UTC'),
    page_id       String,
    user_id       String,
    duration_ms   UInt32,
    user_agent    String,
    ip_address    IPv6,
    region        LowCardinality(String),
    is_bounce     UInt8,
    kafka_offset  Int64,
    kafka_partition Int32,
    processed_time DateTime DEFAULT now(),
    raw_message   String DEFAULT '' -- Добавлено для DLQ
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, page_id, user_id)
TTL event_date + INTERVAL 30 DAY
SETTINGS index_granularity = 8192;

-- 2. Минутные агрегаты (AggregatingMergeTree)
CREATE TABLE page_views_agg_minute
(
    window_start  DateTime,
    page_id       String,
    view_count    AggregateFunction(sum, UInt64),
    total_duration AggregateFunction(sum, UInt64),
    unique_users  AggregateFunction(uniq, String),
    bounce_count  AggregateFunction(sum, UInt8)
) ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(window_start)
ORDER BY (window_start, page_id)
TTL window_start + INTERVAL 7 DAY;

-- 3. Часовые агрегаты (храним только суммы/счётчики для корректного мерджа)
CREATE TABLE page_views_agg_hour
(
    window_start  DateTime,
    page_id       String,
    view_count    UInt64,
    total_duration UInt64,      -- вместо avg_duration
    unique_users  UInt64,
    bounce_count  UInt64       -- вместо bounce_rate
) ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(window_start)
ORDER BY (window_start, page_id)
TTL window_start + INTERVAL 30 DAY;

-- 4. DLQ
CREATE TABLE processing_errors
(
    error_time    DateTime,
    raw_message   String,
    error_reason  String,
    kafka_offset  Int64,
    kafka_partition Int32
) ENGINE = MergeTree()
ORDER BY (error_time)
TTL error_time + INTERVAL 14 DAY;

-- 🔹 MV 1: Сырые → Минутные (исправлены типы)
CREATE MATERIALIZED VIEW page_views_raw_to_minute
TO page_views_agg_minute
AS
SELECT
    toStartOfMinute(event_time) AS window_start,
    page_id,
    sumState(toUInt64(1)) AS view_count,          -- ✅ явный UInt64
    sumState(toUInt64(duration_ms)) AS total_duration, -- ✅ явный UInt64
    uniqState(user_id) AS unique_users,
    sumState(is_bounce) AS bounce_count
FROM page_views_raw
GROUP BY window_start, page_id;

-- 🔹 MV 2: Минутные → Часовые (используем -Merge функции)
CREATE MATERIALIZED VIEW page_views_minute_to_hour
TO page_views_agg_hour
AS
SELECT
    toStartOfHour(window_start) AS window_start,
    page_id,
    sumMerge(view_count) AS view_count,
    sumMerge(total_duration) AS total_duration,
    uniqMerge(unique_users) AS unique_users,
    sumMerge(bounce_count) AS bounce_count
FROM page_views_agg_minute
GROUP BY window_start, page_id;

-- 🔹 MV 3: Ошибки → DLQ
CREATE MATERIALIZED VIEW errors_mv
TO processing_errors
AS
SELECT
    now() AS error_time,
    raw_message,
    'validation_error' AS error_reason,
    kafka_offset,
    kafka_partition
FROM page_views_raw
WHERE page_id = '' OR duration_ms <= 0;

-- 📊 Представление для удобного чтения часовой статистики (расчёт avg/rate на лету)
CREATE VIEW page_views_hourly_metrics AS
SELECT
    window_start,
    page_id,
    view_count,
    unique_users,
    if(view_count = 0, 0, total_duration / view_count) AS avg_duration_ms,
    if(view_count = 0, 0, bounce_count * 100.0 / view_count) AS bounce_rate_pct
FROM page_views_agg_hour;