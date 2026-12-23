from pyspark.sql import SparkSession

GOLD = "hdfs://namenode:9000/logistream/gold/zone_daily"

spark = SparkSession.builder.appName("load_gold_pg").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(GOLD)
props = {"user": "logistream", "password": "logistream", "driver": "org.postgresql.Driver"}

df.write.jdbc(
    url="jdbc:postgresql://serving-postgres:5432/logistream",
    table="gold_zone_daily",
    mode="overwrite",
    properties=props,
)
print(f"[pg] gold_zone_daily: {df.count()} rows loaded")

spark.stop()
