from pyspark.sql import SparkSession, functions as F

SILVER = "hdfs://namenode:9000/logistream/silver"
REF = "hdfs://namenode:9000/logistream/reference"
GOLD = "hdfs://namenode:9000/logistream/gold"

spark = SparkSession.builder.appName("gold_job").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

orders = spark.read.parquet(f"{SILVER}/orders")
delivery = spark.read.parquet(f"{SILVER}/delivery_events")
hubs = spark.read.parquet(f"{REF}/hubs.parquet")
zones = spark.read.parquet(f"{REF}/zones.parquet")

print("order statuses:", sorted([r[0] for r in orders.select("status").distinct().collect()]))
print("delivery event types:", sorted([r[0] for r in delivery.select("event_type").distinct().collect()]))

# one row per order with the first time it reached each status
order_metrics = orders.groupBy("order_id").agg(
    F.first("zone_id", ignorenulls=True).alias("zone_id"),
    F.min(F.when(F.col("status") == "CREATED", F.col("event_time"))).alias("created_at"),
    F.min(F.when(F.col("status") == "ASSIGNED", F.col("event_time"))).alias("assigned_at"),
    F.min(F.when(F.col("status") == "DELIVERED", F.col("event_time"))).alias("delivered_at"),
)

# order-side metrics, grouped by the day the order was created
order_day = (order_metrics
    .filter(F.col("created_at").isNotNull())
    .withColumn("order_date", F.to_date("created_at"))
    .groupBy("zone_id", "order_date")
    .agg(
        F.count("order_id").alias("orders_created"),
        F.count("assigned_at").alias("orders_assigned"),
        F.count("delivered_at").alias("orders_delivered"),
        F.round(F.avg(F.unix_timestamp("assigned_at") - F.unix_timestamp("created_at")) / 60, 2).alias("avg_assign_min"),
        F.round(F.avg(F.unix_timestamp("delivered_at") - F.unix_timestamp("created_at")) / 60, 2).alias("avg_delivery_min"),
    ))

# active couriers per zone per day (courier linked to the order's zone)
courier_day = (delivery
    .join(order_metrics.select("order_id", "zone_id"), "order_id")
    .withColumn("order_date", F.to_date("event_time"))
    .groupBy("zone_id", "order_date")
    .agg(F.countDistinct("courier_id").alias("active_couriers")))

hub_count = (hubs.groupBy("state").agg(F.count("hub_id").alias("hub_count"))
             .withColumnRenamed("state", "zone_id"))

gold = (order_day
    .join(courier_day, ["zone_id", "order_date"], "left")
    .join(hub_count, "zone_id", "left")
    .join(zones.select("zone_id", "state"), "zone_id", "left")
    .fillna({"active_couriers": 0, "hub_count": 0}))

gold.write.mode("overwrite").parquet(f"{GOLD}/zone_daily")
print(f"[gold] zone_daily: {gold.count()} rows written")
gold.orderBy("zone_id", "order_date").show(5, truncate=False)

spark.stop()

