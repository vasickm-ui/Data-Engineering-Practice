# -*- coding: utf-8 -*-
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, coalesce, lit, count, countDistinct, round as spark_round, sum as spark_sum
from pyspark.sql.window import Window

spark = SparkSession.builder \
    .appName("BlueskyAggregateByLanguage") \
    .master("spark://spark-master:7077") \
    .getOrCreate()

df = spark.read.json("hdfs://namenode:9000/data/bluesky/cleaned/")

posts = df.withColumn("language", coalesce(col("language"), lit("unknown")))

by_language = posts.groupBy("language").agg(
    count("*").alias("post_count"),
    countDistinct("user_did").alias("user_count")
)

total = Window.partitionBy()

result = by_language \
    .withColumn("post_share_pct", spark_round(col("post_count") * 100.0 / spark_sum("post_count").over(total), 2)) \
    .orderBy(col("post_count").desc())

print("=== Number of languages: %d ===" % result.count())

result.write.mode("overwrite").json("hdfs://namenode:9000/data/bluesky/aggregated/by_language/")

print("=== Write to HDFS finished ===")

spark.stop()
