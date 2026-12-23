from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import StreamTableEnvironment

# Environment: checkpointing is required, or the HDFS files are never finalized
env = StreamExecutionEnvironment.get_execution_environment()
env.set_parallelism(1)
env.enable_checkpointing(30000)
t_env = StreamTableEnvironment.create(env)
# UTC session time zone, so dt/hr and event_time are computed in UTC
t_env.get_config().set("table.local-time-zone", "UTC")

# Source: Kafka orders.events. event_ts is ISO 8601 UTC, e.g. 2018-11-12T00:56:24+00:00
# (it may carry microseconds), so only the first 19 chars are parsed (second precision).
t_env.execute_sql("""
CREATE TABLE orders_src (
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

# Sink: JSON files on HDFS, partitioned by day and hour.
# dt and hr are physical columns (a sink cannot write computed columns);
# they are computed in the INSERT and are not written inside the JSON files.
# Short rolling interval so files are finalized soon after checkpoints (demo friendly).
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

# Source: Kafka courier.locations (same pattern as orders_src)
t_env.execute_sql("""
CREATE TABLE courier_src (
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

# Source: Kafka delivery.events (same pattern as orders_src)
t_env.execute_sql("""
CREATE TABLE delivery_src (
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

# Sink: courier locations on HDFS (same pattern as orders_bronze)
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

# Sink: delivery events on HDFS (same pattern as orders_bronze)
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

# One statement set, so all three sinks run in a single job.
# ingest_ts: CURRENT_TIMESTAMP evaluated in the INSERT (per record in streaming mode)
stmt_set = t_env.create_statement_set()
stmt_set.add_insert_sql("""
INSERT INTO orders_bronze
SELECT
    order_id, customer_id, status, zone_id, event_ts,
    kafka_topic, kafka_partition, kafka_offset,
    CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) AS ingest_ts,
    DATE_FORMAT(event_time, 'yyyy-MM-dd') AS dt,
    DATE_FORMAT(event_time, 'HH') AS hr
FROM orders_src
""")
stmt_set.add_insert_sql("""
INSERT INTO courier_bronze
SELECT
    courier_id, lat, lon, event_ts,
    kafka_topic, kafka_partition, kafka_offset,
    CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) AS ingest_ts,
    DATE_FORMAT(event_time, 'yyyy-MM-dd') AS dt,
    DATE_FORMAT(event_time, 'HH') AS hr
FROM courier_src
""")
stmt_set.add_insert_sql("""
INSERT INTO delivery_bronze
SELECT
    order_id, courier_id, event_type, event_ts,
    kafka_topic, kafka_partition, kafka_offset,
    CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) AS ingest_ts,
    DATE_FORMAT(event_time, 'yyyy-MM-dd') AS dt,
    DATE_FORMAT(event_time, 'HH') AS hr
FROM delivery_src
""")
result = stmt_set.execute()

print("Job submitted: orders.events, courier.locations, delivery.events -> hdfs://namenode:9000/logistream/bronze/")
result.wait()  # keep the job running
