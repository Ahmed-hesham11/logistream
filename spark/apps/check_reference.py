from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("check_reference").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

for name in ["hubs", "zones"]:
    df = spark.read.parquet(f"hdfs://namenode:9000/logistream/reference/{name}.parquet")
    print(f"=== {name} ===")
    df.printSchema()
    print("rows:", df.count())
    df.show(3, truncate=False)

spark.stop()
