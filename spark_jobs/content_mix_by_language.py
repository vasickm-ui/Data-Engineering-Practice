# -*- coding: utf-8 -*-
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, grouping, lit, round as spark_round, sum as spark_sum, when

SILVER_PATH = "hdfs://namenode:9000/data/bluesky/jetstream/silver/posts"
GOLD_PATH = "hdfs://namenode:9000/data/bluesky/jetstream/gold/content_mix_by_language"

JDBC_URL = "jdbc:postgresql://postgres:5432/bluesky_db"
JDBC_TABLE = "content_mix_by_language"
JDBC_PROPERTIES = {
    "user": "spark_user",
    "password": "spark_password",
    "driver": "org.postgresql.Driver"
}

MEDIA_TYPES = ["image", "video", "link", "none"]

spark = SparkSession.builder \
    .appName("BlueskyContentMixByLanguage") \
    .master("spark://spark-master:7077") \
    .getOrCreate()

posts = spark.read.parquet(SILVER_PATH)

# Step 1: one row per (language, post_type), one column per media type.
# Listing the pivot values avoids an extra pass over the data to find them.
pivoted = posts.groupBy("language", "post_type") \
    .pivot("media_type", MEDIA_TYPES) \
    .count() \
    .na.fill(0, MEDIA_TYPES)

# Step 2: subtotals per language and a grand total.
# Spark does not allow pivot after rollup, so the rollup runs on the pivoted result.
rolled = pivoted.rollup("language", "post_type").agg(
    *([spark_sum(m).alias(m) for m in MEDIA_TYPES] +
      [grouping("language").alias("is_all_languages"),
       grouping("post_type").alias("is_all_types")])
)

# Step 3: rollup marks subtotal rows with null; grouping() tells them apart, so they get the label "all".
total = col("image") + col("video") + col("link") + col("none")

result = rolled.select(
    when(col("is_all_languages") == 1, lit("all")).otherwise(col("language")).alias("language"),
    when(col("is_all_types") == 1, lit("all")).otherwise(col("post_type")).alias("post_type"),
    *([col(m) for m in MEDIA_TYPES] +
      [total.alias("total"),
       spark_round((total - col("none")) * 100.0 / total, 2).alias("media_pct")])
).orderBy(col("language"), col("post_type"))

result.cache()

result.write.mode("overwrite").parquet(GOLD_PATH)
print("=== Written to HDFS gold: %d rows ===" % result.count())

result.write.mode("overwrite").jdbc(JDBC_URL, JDBC_TABLE, properties=JDBC_PROPERTIES)
print("=== Written to PostgreSQL table %s ===" % JDBC_TABLE)

spark.stop()
