# -*- coding: utf-8 -*-
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, coalesce, lit

BRONZE_PATH = "hdfs://namenode:9000/data/bluesky/jetstream/bronze"
SILVER_PATH = "hdfs://namenode:9000/data/bluesky/jetstream/silver/posts"

spark = SparkSession.builder \
    .appName("BlueskyFilterCommit") \
    .master("spark://spark-master:7077") \
    .getOrCreate()

df = spark.read.option("recursiveFileLookup", "true").json(BRONZE_PATH)

posts = df.filter(
    (col("kind") == "commit") &
    (col("commit.operation") == "create") &
    (col("commit.collection") == "app.bsky.feed.post") &
    (col("commit.record.text").isNotNull()) &
    (col("commit.record.text") != "")
)

cleaned = posts.select(
    col("did").alias("user_did"),
    col("commit.rkey").alias("rkey"),
    col("commit.record.text").alias("text"),
    coalesce(col("commit.record.langs")[0], lit("unknown")).alias("language"),
    col("commit.record.createdAt").alias("created_at"),
    (col("time_us") / 1000000).cast("timestamp").alias("event_time"),
    col("time_us")
).dropDuplicates(["user_did", "rkey"])

cleaned.write.mode("overwrite").parquet(SILVER_PATH)

print("=== Cleaned posts written to silver: %d ===" % spark.read.parquet(SILVER_PATH).count())

spark.stop()
