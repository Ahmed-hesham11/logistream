from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import StructType, StructField, StringType

BRONZE = "hdfs://namenode:9000/logistream/bronze"
SILVER = "hdfs://namenode:9000/logistream/silver"

spark = SparkSession.builder.appName("silver_job").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

def read_bronze(topic, fields):
    schema = StructType([StructField(f, StringType(), True) for f in fields])
    return (spark.read.schema(schema)
            .option("pathGlobFilter", "part-*")
            .json(f"{BRONZE}/{topic}"))

def event_time(col):
    # same approach as the Flink job: keep the first 19 chars (yyyy-MM-ddTHH:mm:ss)
    return F.to_timestamp(F.substring(col, 1, 19), "yyyy-MM-dd'T'HH:mm:ss")

def latest_per(df, keys):
    # keep the newest event per key; ingest_ts and offset break ties
    newest_first = Window.partitionBy(*keys).orderBy(
        F.col("event_time").desc(), F.col("ingest_ts").desc(),
        F.col("kafka_offset").cast("long").desc())
    return (df.withColumn("rn", F.row_number().over(newest_first))
              .filter(F.col("rn") == 1)
              .drop("rn"))

def write_silver(df, topic, keys, keep_latest=False):
    valid = df.filter(F.col("event_time").isNotNull())
    deduped = latest_per(valid, keys) if keep_latest else valid.dropDuplicates(keys)
    out = (deduped
             .withColumn("event_date", F.to_date("event_time"))
             .withColumn("kafka_partition", F.col("kafka_partition").cast("int"))
             .withColumn("kafka_offset", F.col("kafka_offset").cast("long"))
             .withColumn("ingest_time", F.to_timestamp("ingest_ts"))
             .drop("event_ts", "ingest_ts", "dt", "hr"))
    out.write.mode("overwrite").partitionBy("event_date").parquet(f"{SILVER}/{topic}")
    print(f"[silver] {topic}: {out.count()} rows written")

KAFKA = ["kafka_topic", "kafka_partition", "kafka_offset", "ingest_ts", "event_ts"]

# orders
orders = read_bronze("orders_events",
                     ["order_id", "customer_id", "status", "zone_id"] + KAFKA)
orders = orders.withColumn("event_time", event_time("event_ts"))
write_silver(orders, "orders", ["order_id", "status"], keep_latest=True)

# courier locations
courier = read_bronze("courier_locations", ["courier_id", "lat", "lon"] + KAFKA)
courier = (courier.withColumn("event_time", event_time("event_ts"))
                  .withColumn("lat", F.col("lat").cast("double"))
                  .withColumn("lon", F.col("lon").cast("double")))
write_silver(courier, "courier_locations", ["courier_id", "event_time"])

# delivery events
delivery = read_bronze("delivery_events",
                       ["order_id", "courier_id", "event_type"] + KAFKA)
delivery = delivery.withColumn("event_time", event_time("event_ts"))
write_silver(delivery, "delivery_events",
             ["order_id", "courier_id", "event_type"], keep_latest=True)

spark.stop()
