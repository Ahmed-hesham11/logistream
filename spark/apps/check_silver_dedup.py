"""Read-only check of the Silver dedup rule on one Bronze day. Writes nothing."""
from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import StructType, StructField, StringType

BRONZE = "hdfs://namenode:9000/logistream/bronze"
DAY = "2018-11-13"
KAFKA = ["kafka_topic", "kafka_partition", "kafka_offset", "ingest_ts", "event_ts"]

spark = SparkSession.builder.appName("check_silver_dedup").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def read_day(topic, fields):
    schema = StructType([StructField(f, StringType(), True) for f in fields + KAFKA])
    df = (spark.read.schema(schema).option("pathGlobFilter", "part-*")
          .json(f"{BRONZE}/{topic}/dt={DAY}"))
    return df.withColumn("event_time", F.to_timestamp(F.substring("event_ts", 1, 19), "yyyy-MM-dd'T'HH:mm:ss"))


def latest_per(df, keys):
    # same rule as silver_job.py
    newest_first = Window.partitionBy(*keys).orderBy(
        F.col("event_time").desc(), F.col("ingest_ts").desc(),
        F.col("kafka_offset").cast("long").desc())
    return (df.withColumn("rn", F.row_number().over(newest_first))
              .filter(F.col("rn") == 1)
              .drop("rn"))


def repeated(df, keys):
    return df.groupBy(*keys).count().filter("count > 1").count()


for topic, fields, keys, extra in [
    ("orders_events", ["order_id", "customer_id", "status", "zone_id"], ["order_id", "status"], None),
    ("delivery_events", ["order_id", "courier_id", "event_type"],
     ["order_id", "courier_id", "event_type"], ["order_id", "event_type"]),
]:
    # snapshot once, Flink keeps adding files while this runs
    df = read_day(topic, fields).filter(F.col("event_time").isNotNull()).cache()
    out = latest_per(df, keys).cache()
    old_rule = df.dropDuplicates(keys + ["event_time"]).count()
    print(f"[check] {topic} dt={DAY}: rows before={df.count()} after={out.count()} (old rule would keep {old_rule})")
    print(f"[check] {topic}: groups with >1 row by {keys}: before={repeated(df, keys)} after={repeated(out, keys)}")
    if extra:
        print(f"[check] {topic}: groups with >1 row by {extra} after dedup={repeated(out, extra)}")
    if topic == "orders_events":
        t = out.groupBy("order_id").pivot("status", ["CREATED", "ASSIGNED", "PICKED_UP", "DELIVERED"]).agg(F.first("event_time"))
        bad = t.filter((F.col("ASSIGNED") < F.col("CREATED")) | (F.col("PICKED_UP") < F.col("ASSIGNED"))
                       | (F.col("DELIVERED") < F.col("PICKED_UP"))).count()
        print(f"[check] orders with lifecycle steps out of time order (within the day)={bad}")

spark.stop()
