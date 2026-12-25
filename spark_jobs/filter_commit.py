# -*- coding: utf-8 -*-
import argparse
import sys
from datetime import date, datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, coalesce, lit, regexp_extract, to_timestamp, when
from pyspark.sql.utils import AnalysisException

BRONZE_PATH = "hdfs://namenode:9000/data/bluesky/jetstream/bronze"
SILVER_PATH = "hdfs://namenode:9000/data/bluesky/jetstream/silver/posts"

# Post URIs look like at://did:plc:abc123/app.bsky.feed.post/3n4xxbploss23
URI_DID = r"^at://([^/]+)/"
URI_RKEY = r"/([^/]+)$"


def parse_args():
    parser = argparse.ArgumentParser(description="Filter Jetstream commit events from bronze to silver for one day")
    parser.add_argument(
        "--date",
        default=(date.today() - timedelta(days=1)).isoformat(),
        help="day to process, YYYY-MM-DD (default: yesterday)"
    )
    args = parser.parse_args()
    try:
        datetime.strptime(args.date, "%Y-%m-%d")
    except ValueError:
        parser.error("--date must be in YYYY-MM-DD format, got %s" % args.date)
    return args


args = parse_args()
bronze_day = "%s/dt=%s" % (BRONZE_PATH, args.date)

spark = SparkSession.builder \
    .appName("BlueskyFilterCommit-%s" % args.date) \
    .master("spark://spark-master:7077") \
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic") \
    .getOrCreate()

try:
    df = spark.read.json(bronze_day)
except AnalysisException:
    print("=== No bronze data for %s at %s ===" % (args.date, bronze_day))
    spark.stop()
    sys.exit(1)

posts = df.filter(
    (col("kind") == "commit") &
    (col("commit.operation") == "create") &
    (col("commit.collection") == "app.bsky.feed.post") &
    (col("commit.record.text").isNotNull()) &
    (col("commit.record.text") != "")
)

record = "commit.record."
embed_type = col(record + "embed.`$type`")
# recordWithMedia is a quoted post plus media; the media type is one level deeper
media_source = when(embed_type == "app.bsky.embed.recordWithMedia", col(record + "embed.media.`$type`")) \
    .otherwise(embed_type)

post_type = when(col(record + "reply.root.uri").isNotNull(), "reply") \
    .when(embed_type.isin("app.bsky.embed.record", "app.bsky.embed.recordWithMedia"), "quote") \
    .otherwise("original")

media_type = when(media_source.isin("app.bsky.embed.images", "app.bsky.embed.gallery"), "image") \
    .when(media_source == "app.bsky.embed.video", "video") \
    .when(media_source == "app.bsky.embed.external", "link") \
    .otherwise("none")

cleaned = posts.select(
    col("did").alias("user_did"),
    col("commit.rkey").alias("rkey"),
    col(record + "text").alias("text"),
    coalesce(col(record + "langs")[0], lit("unknown")).alias("language"),
    col(record + "createdAt").alias("created_at"),
    to_timestamp(col(record + "createdAt")).alias("created_ts"),
    (col("time_us") / 1000000).cast("timestamp").alias("event_time"),
    col("time_us"),
    post_type.alias("post_type"),
    media_type.alias("media_type"),
    regexp_extract(col(record + "reply.root.uri"), URI_DID, 1).alias("reply_root_did"),
    regexp_extract(col(record + "reply.root.uri"), URI_RKEY, 1).alias("reply_root_rkey"),
    regexp_extract(col(record + "reply.parent.uri"), URI_DID, 1).alias("reply_parent_did"),
    regexp_extract(col(record + "reply.parent.uri"), URI_RKEY, 1).alias("reply_parent_rkey")
).dropDuplicates(["user_did", "rkey"]) \
 .withColumn("dt", lit(args.date))

cleaned.write.mode("overwrite").partitionBy("dt").parquet(SILVER_PATH)

written = spark.read.parquet("%s/dt=%s" % (SILVER_PATH, args.date)).count()
print("=== %s: %d cleaned posts written to %s/dt=%s ===" % (args.date, written, SILVER_PATH, args.date))

spark.stop()
