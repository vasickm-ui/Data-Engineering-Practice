# -*- coding: utf-8 -*-
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("BlueskyDataCleaning") \
    .master("spark://spark-master:7077") \
    .getOrCreate()

df = spark.read.json("hdfs://namenode:9000/data/bluesky/raw/*")

posts = df.filter(
    (col("commit.collection") == "app.bsky.feed.post") &
    (col("commit.operation") == "create") &
    (col("commit.record.text").isNotNull()) &
    (col("commit.record.text") != "")
)

cleaned = posts.select(
    col("did").alias("user_did"),
    col("commit.record.text").alias("text"),
    col("commit.record.langs")[0].alias("language"),
    col("commit.record.createdAt").alias("created_at"),
    col("time_us").alias("time_us")
)

print("=== Broj ociscenih postova: %d ===" % cleaned.count())

cleaned.write.mode("overwrite").json("hdfs://namenode:9000/data/bluesky/cleaned/")

print("=== Upis u HDFS zavrsen ===")

spark.stop()