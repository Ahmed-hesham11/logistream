from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import StreamTableEnvironment

# Environment: parallelism 1, checkpoint every 30 s
env = StreamExecutionEnvironment.get_execution_environment()
env.set_parallelism(1)
env.enable_checkpointing(30000)
t_env = StreamTableEnvironment.create(env)
t_env.get_config().set("table.local-time-zone", "UTC")
# Idle Kafka partitions must not hold back the watermark
t_env.get_config().set("table.exec.source.idle-timeout", "10 s")

# Sources: same event_time expression as flink_bronze.py (event_ts is ISO 8601 UTC)
t_env.execute_sql("""
CREATE TABLE orders_src (
    order_id STRING,
    status STRING,
    zone_id STRING,
    event_ts STRING,
    event_time AS TO_TIMESTAMP(SUBSTRING(event_ts, 1, 19), 'yyyy-MM-dd''T''HH:mm:ss'),
    WATERMARK FOR event_time AS event_time - INTERVAL '1' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders.events',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'logistream-kpi',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
)
""")

t_env.execute_sql("""
CREATE TABLE courier_src (
    courier_id STRING,
    event_ts STRING,
    event_time AS TO_TIMESTAMP(SUBSTRING(event_ts, 1, 19), 'yyyy-MM-dd''T''HH:mm:ss'),
    WATERMARK FOR event_time AS event_time - INTERVAL '1' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'courier.locations',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'logistream-kpi',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
)
""")

# Live map source: its own group, new messages only (replayed history would look fresh)
t_env.execute_sql("""
CREATE TABLE courier_live_src (
    courier_id STRING,
    lat DOUBLE,
    lon DOUBLE,
    zone_id STRING,
    order_id STRING,
    status STRING,
    dst_lat DOUBLE,
    dst_lon DOUBLE
) WITH (
    'connector' = 'kafka',
    'topic' = 'courier.locations',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'logistream-live',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
)
""")

# Sinks: PostgreSQL tables (upsert on the primary key, so re-runs overwrite windows)
t_env.execute_sql("""
CREATE TABLE kpi_zone_5m (
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    zone_id STRING,
    orders_created BIGINT,
    orders_delivered BIGINT,
    PRIMARY KEY (window_start, zone_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://serving-postgres:5432/logistream',
    'table-name' = 'kpi_zone_5m',
    'username' = 'logistream',
    'password' = 'logistream',
    'sink.buffer-flush.interval' = '2 s'
)
""")

t_env.execute_sql("""
CREATE TABLE kpi_couriers_5m (
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    active_couriers BIGINT,
    PRIMARY KEY (window_start) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://serving-postgres:5432/logistream',
    'table-name' = 'kpi_couriers_5m',
    'username' = 'logistream',
    'password' = 'logistream',
    'sink.buffer-flush.interval' = '2 s'
)
""")

# Live map sink: one row per courier, holding the latest position
t_env.execute_sql("""
CREATE TABLE live_courier_positions (
    courier_id STRING,
    lat DOUBLE,
    lon DOUBLE,
    zone_id STRING,
    order_id STRING,
    status STRING,
    updated_at TIMESTAMP(3),
    dst_lat DOUBLE,
    dst_lon DOUBLE,
    PRIMARY KEY (courier_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://serving-postgres:5432/logistream',
    'table-name' = 'live_courier_positions',
    'username' = 'logistream',
    'password' = 'logistream',
    'sink.buffer-flush.interval' = '2 s'
)
""")

# Bronze sources and HDFS sinks, same definitions as flink_bronze.py
t_env.execute_sql("""
CREATE TABLE bronze_orders_src (
    order_id STRING,
    customer_id STRING,
    status STRING,
    zone_id STRING,
    event_ts STRING,
    kafka_topic STRING METADATA FROM 'topic' VIRTUAL,
    kafka_partition INT METADATA FROM 'partition' VIRTUAL,
    kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL,
    event_time AS TO_TIMESTAMP(SUBSTRING(event_ts, 1, 19), 'yyyy-MM-dd''T''HH:mm:ss'),
    WATERMARK FOR event_time AS event_time - INTERVAL '1' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders.events',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'logistream-bronze',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
)
""")

t_env.execute_sql("""
CREATE TABLE orders_bronze (
    order_id STRING,
    customer_id STRING,
    status STRING,
    zone_id STRING,
    event_ts STRING,
    kafka_topic STRING,
    kafka_partition INT,
    kafka_offset BIGINT,
    ingest_ts TIMESTAMP(3),
    dt STRING,
    hr STRING
) PARTITIONED BY (dt, hr) WITH (
    'connector' = 'filesystem',
    'path' = 'hdfs://namenode:9000/logistream/bronze/orders_events',
    'format' = 'json',
    'sink.rolling-policy.rollover-interval' = '30 s',
    'sink.rolling-policy.check-interval' = '10 s'
)
""")

t_env.execute_sql("""
CREATE TABLE bronze_courier_src (
    courier_id STRING,
    lat DOUBLE,
    lon DOUBLE,
    event_ts STRING,
    kafka_topic STRING METADATA FROM 'topic' VIRTUAL,
    kafka_partition INT METADATA FROM 'partition' VIRTUAL,
    kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL,
    event_time AS TO_TIMESTAMP(SUBSTRING(event_ts, 1, 19), 'yyyy-MM-dd''T''HH:mm:ss'),
    WATERMARK FOR event_time AS event_time - INTERVAL '1' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'courier.locations',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'logistream-bronze',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
)
""")

t_env.execute_sql("""
CREATE TABLE bronze_delivery_src (
    order_id STRING,
    courier_id STRING,
    event_type STRING,
    event_ts STRING,
    kafka_topic STRING METADATA FROM 'topic' VIRTUAL,
    kafka_partition INT METADATA FROM 'partition' VIRTUAL,
    kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL,
    event_time AS TO_TIMESTAMP(SUBSTRING(event_ts, 1, 19), 'yyyy-MM-dd''T''HH:mm:ss'),
    WATERMARK FOR event_time AS event_time - INTERVAL '1' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'delivery.events',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'logistream-bronze',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
)
""")

t_env.execute_sql("""
CREATE TABLE courier_bronze (
    courier_id STRING,
    lat DOUBLE,
    lon DOUBLE,
    event_ts STRING,
    kafka_topic STRING,
    kafka_partition INT,
    kafka_offset BIGINT,
    ingest_ts TIMESTAMP(3),
    dt STRING,
    hr STRING
) PARTITIONED BY (dt, hr) WITH (
    'connector' = 'filesystem',
    'path' = 'hdfs://namenode:9000/logistream/bronze/courier_locations',
    'format' = 'json',
    'sink.rolling-policy.rollover-interval' = '30 s',
    'sink.rolling-policy.check-interval' = '10 s'
)
""")

t_env.execute_sql("""
CREATE TABLE delivery_bronze (
    order_id STRING,
    courier_id STRING,
    event_type STRING,
    event_ts STRING,
    kafka_topic STRING,
    kafka_partition INT,
    kafka_offset BIGINT,
    ingest_ts TIMESTAMP(3),
    dt STRING,
    hr STRING
) PARTITIONED BY (dt, hr) WITH (
    'connector' = 'filesystem',
    'path' = 'hdfs://namenode:9000/logistream/bronze/delivery_events',
    'format' = 'json',
    'sink.rolling-policy.rollover-interval' = '30 s',
    'sink.rolling-policy.check-interval' = '10 s'
)
""")

# One statement set, so both KPIs run in a single job (5-minute tumbling windows)
stmt_set = t_env.create_statement_set()

# Orders created and delivered per zone
stmt_set.add_insert_sql("""
INSERT INTO kpi_zone_5m
SELECT
    window_start, window_end, zone_id,
    CAST(SUM(CASE WHEN status = 'CREATED' THEN 1 ELSE 0 END) AS BIGINT) AS orders_created,
    CAST(SUM(CASE WHEN status = 'DELIVERED' THEN 1 ELSE 0 END) AS BIGINT) AS orders_delivered
FROM TABLE(TUMBLE(TABLE orders_src, DESCRIPTOR(event_time), INTERVAL '5' MINUTES))
GROUP BY window_start, window_end, zone_id
""")

# Active couriers: distinct couriers that sent a location in the window
stmt_set.add_insert_sql("""
INSERT INTO kpi_couriers_5m
SELECT
    window_start, window_end,
    CAST(COUNT(DISTINCT courier_id) AS BIGINT) AS active_couriers
FROM TABLE(TUMBLE(TABLE courier_src, DESCRIPTOR(event_time), INTERVAL '5' MINUTES))
GROUP BY window_start, window_end
""")

# Latest courier position for the live map (updated_at = processing time, UTC)
stmt_set.add_insert_sql("""
INSERT INTO live_courier_positions
SELECT
    courier_id, lat, lon, zone_id, order_id, status,
    CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) AS updated_at,
    dst_lat, dst_lon
FROM courier_live_src
WHERE courier_id IS NOT NULL AND order_id IS NOT NULL
""")

# Bronze: raw events to HDFS (files are finalized at each checkpoint)
stmt_set.add_insert_sql("""
INSERT INTO orders_bronze
SELECT
    order_id, customer_id, status, zone_id, event_ts,
    kafka_topic, kafka_partition, kafka_offset,
    CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) AS ingest_ts,
    DATE_FORMAT(event_time, 'yyyy-MM-dd') AS dt,
    DATE_FORMAT(event_time, 'HH') AS hr
FROM bronze_orders_src
""")
stmt_set.add_insert_sql("""
INSERT INTO courier_bronze
SELECT
    courier_id, lat, lon, event_ts,
    kafka_topic, kafka_partition, kafka_offset,
    CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) AS ingest_ts,
    DATE_FORMAT(event_time, 'yyyy-MM-dd') AS dt,
    DATE_FORMAT(event_time, 'HH') AS hr
FROM bronze_courier_src
""")
stmt_set.add_insert_sql("""
INSERT INTO delivery_bronze
SELECT
    order_id, courier_id, event_type, event_ts,
    kafka_topic, kafka_partition, kafka_offset,
    CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) AS ingest_ts,
    DATE_FORMAT(event_time, 'yyyy-MM-dd') AS dt,
    DATE_FORMAT(event_time, 'HH') AS hr
FROM bronze_delivery_src
""")
result = stmt_set.execute()

print("Job submitted: orders.events, courier.locations -> kpi_zone_5m, kpi_couriers_5m, live_courier_positions (PostgreSQL) + Bronze (HDFS)")
result.wait()  # keep the job running
