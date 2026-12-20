# -*- coding: utf-8 -*-
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, countDistinct, min as spark_min, max as spark_max, round as spark_round, sum as spark_sum
from pyspark.sql.window import Window

SILVER_PATH = "hdfs://namenode:9000/data/bluesky/jetstream/silver/posts"
GOLD_PATH = "hdfs://namenode:9000/data/bluesky/jetstream/gold/posts_by_language"

JDBC_URL = "jdbc:postgresql://postgres:5432/bluesky_db"
JDBC_TABLE = "posts_by_language"
JDBC_PROPERTIES = {
    "user": "spark_user",
    "password": "spark_password",
    "driver": "org.postgresql.Driver"
}

spark = SparkSession.builder \
    .appName("BlueskyAggregatePostsByLanguage") \
    .master("spark://spark-master:7077") \
    .getOrCreate()

posts = spark.read.parquet(SILVER_PATH)

by_language = posts.groupBy("language").agg(
    count("*").alias("post_count"),
    countDistinct("user_did").alias("user_count"),
    spark_min("event_time").alias("first_event"),
    spark_max("event_time").alias("last_event")
)

result = by_language \
    .withColumn("post_share_pct", spark_round(col("post_count") * 100.0 / spark_sum("post_count").over(Window.partitionBy()), 2)) \
    .orderBy(col("post_count").desc())

result.cache()

result.write.mode("overwrite").parquet(GOLD_PATH)
print("=== Written to HDFS gold: %d languages ===" % result.count())

result.write.mode("overwrite").jdbc(JDBC_URL, JDBC_TABLE, properties=JDBC_PROPERTIES)
print("=== Written to PostgreSQL table %s ===" % JDBC_TABLE)

spark.stop()
