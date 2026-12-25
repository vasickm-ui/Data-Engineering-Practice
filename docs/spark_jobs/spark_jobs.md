# Spark jobs

Batch jobs that process the Jetstream data written to HDFS by the NiFi `jetstream_flow`. The data moves through three layers:

- bronze: raw Jetstream events (JSONL), written by NiFi
- silver: cleaned posts (Parquet), written by `filter_commit.py`
- gold: aggregated results (Parquet and PostgreSQL), written by `aggregate_posts_by_language.py` and `content_mix_by_language.py`

The `spark_jobs` folder is mounted into the Spark containers as `/spark_jobs`. Jobs run on the cluster at `spark://spark-master:7077`.

## filter_commit.py

Processes one day at a time. Reads the raw events of that day, keeps only new posts with text and writes them as a flat table.

- Input: `/data/bluesky/jetstream/bronze/dt=YYYY-MM-DD` (JSON)
- Output: `/data/bluesky/jetstream/silver/posts/dt=YYYY-MM-DD` (Parquet)
- Argument: `--date YYYY-MM-DD`, the day to process. Defaults to yesterday, the last complete day.

The NiFi `PutHDFS` processor has to write bronze files into daily folders, with Directory set to `/data/bluesky/jetstream/bronze/dt=${now():format('yyyy-MM-dd')}`. If the folder for the given date does not exist, the job stops with an error message.

### Protection against duplicates

The silver layer is partitioned by day (`dt` column, one folder per day). The job uses dynamic partition overwrite (`spark.sql.sources.partitionOverwriteMode=dynamic`), so a run replaces only the folder of the processed day and leaves other days untouched. Running the job twice for the same date gives the same result, with no duplicated rows.

Filters, all of which must be true:

- `kind` is `commit`, so `identity` and `account` events are dropped
- `commit.operation` is `create`, so updates and deletions are dropped
- `commit.collection` is `app.bsky.feed.post`, so likes, follows and other records are dropped
- `commit.record.text` is not null and not empty

Duplicate posts within the day (same `user_did` and `rkey`) are removed.

Output schema:

| Column | Source field | Type | Description |
|---|---|---|---|
| `user_did` | `did` | string | ID of the post author |
| `rkey` | `commit.rkey` | string | post key, unique per author |
| `text` | `commit.record.text` | string | post text |
| `language` | `commit.record.langs[0]` | string | first language tag, `unknown` if missing |
| `created_at` | `commit.record.createdAt` | string | creation time set by the client, as received |
| `created_ts` | `commit.record.createdAt` | timestamp | the same time parsed into a timestamp |
| `event_time` | `time_us` | timestamp | time the event reached Jetstream |
| `time_us` | `time_us` | long | same time in microseconds |
| `post_type` | `reply`, `embed.$type` | string | `reply`, `quote` or `original` (see below) |
| `media_type` | `embed.$type`, `embed.media.$type` | string | `image`, `video`, `link` or `none` (see below) |
| `reply_root_did` | `reply.root.uri` | string | author of the first post in the thread, null if not a reply |
| `reply_root_rkey` | `reply.root.uri` | string | key of the first post in the thread |
| `reply_parent_did` | `reply.parent.uri` | string | author of the post being answered directly |
| `reply_parent_rkey` | `reply.parent.uri` | string | key of the post being answered directly |
| `dt` | `--date` argument | date | processed day, used as the partition folder |

### Post type and media type

`post_type` is decided in this order:

1. `reply` if the post has `reply.root`, meaning it answers another post
2. `quote` if the embed is `app.bsky.embed.record` or `app.bsky.embed.recordWithMedia`, meaning it quotes another post
3. `original` otherwise

`media_type` comes from the embed type. For `recordWithMedia` (a quoted post with an attached image, video or link) the type is read one level deeper, from `embed.media.$type`.

| Embed type | `media_type` |
|---|---|
| `app.bsky.embed.images`, `app.bsky.embed.gallery` | `image` |
| `app.bsky.embed.video` | `video` |
| `app.bsky.embed.external` (link card) | `link` |
| no embed, or `app.bsky.embed.record` only | `none` |

Post references have the form `at://<did>/app.bsky.feed.post/<rkey>`. The DID and rkey are taken out with `regexp_extract`, so a reply can be joined with the post it answers on `(user_did, rkey)`.

`createdAt` comes in several formats (with or without milliseconds, `Z` or `+00:00`). `to_timestamp` without a pattern parses all of them; on 2026-12-18 no value failed.

The JSON schema is inferred from the data. If a day has no post with a given field, for example no `recordWithMedia` embed at all, `embed.media` does not exist in that day's schema and the job fails. An explicit schema would remove this risk.

## aggregate_posts_by_language.py

Groups the cleaned posts by language.

- Input: `/data/bluesky/jetstream/silver/posts`
- Output: `/data/bluesky/jetstream/gold/posts_by_language` (Parquet) and the PostgreSQL table `posts_by_language` in `bluesky_db`. Both are overwritten on every run.

Output schema:

| Column | Type | Description |
|---|---|---|
| `language` | string | language tag |
| `post_count` | long | number of posts in this language |
| `user_count` | long | number of distinct authors |
| `first_event` | timestamp | earliest post in this language |
| `last_event` | timestamp | latest post in this language |
| `post_share_pct` | double | share of all posts, in percent |

HDFS keeps the result as part of the data lake. PostgreSQL serves it to the visualization tools in phase V.

## content_mix_by_language.py

Shows what kind of content is posted in each language: how many posts are originals, replies or quotes, and how many of them carry an image, a video or a link.

- Input: `/data/bluesky/jetstream/silver/posts` (columns `language`, `post_type`, `media_type`)
- Output: `/data/bluesky/jetstream/gold/content_mix_by_language` (Parquet) and the PostgreSQL table `content_mix_by_language`. Both are overwritten on every run.

The job works in three steps:

1. `groupBy("language", "post_type")` with `pivot("media_type")` turns the media types from rows into columns, so each (language, post type) pair is one row. The pivot values are listed in the code, which saves Spark an extra pass over the data to find them.
2. `rollup("language", "post_type")` on the pivoted result adds subtotal rows: one per language for all post types, and one grand total row. Spark does not allow `pivot` after `rollup`, which is why the pivot comes first.
3. Rollup marks subtotal rows with null in the grouped column. `grouping()` returns 1 for those rows, and they get the label `all` instead of null.

Output schema:

| Column | Type | Description |
|---|---|---|
| `language` | string | language tag, `all` in the grand total row |
| `post_type` | string | `original`, `reply`, `quote`, or `all` in subtotal rows |
| `image` | long | posts with an image or gallery |
| `video` | long | posts with a video |
| `link` | long | posts with a link card |
| `none` | long | posts without media |
| `total` | long | sum of the four media columns |
| `media_pct` | double | share of posts with any media, in percent |

When querying, filter on `post_type` and `language` to avoid counting the same posts twice. For example, `WHERE post_type = 'all' AND language <> 'all'` gives one row per language, and `WHERE language = 'all' AND post_type = 'all'` gives the grand total.

Results for 2026-12-18: 253 rows. 29.4% of all posts carry media. Japanese posts are replies in 26.5% of cases, while German and Dutch posts are replies in about 67%. Posts without a language tag carry media in 62.8% of cases, more than any tagged language.

## Running

Run the jobs in order. The gold jobs only read silver, so they can run in any order after `filter_commit.py`:

```
docker exec -it bluesky-spark-master /spark/bin/spark-submit /spark_jobs/filter_commit.py --date 2026-12-21
docker exec -it bluesky-spark-master /spark/bin/spark-submit --packages org.postgresql:postgresql:42.7.3 /spark_jobs/aggregate_posts_by_language.py
docker exec -it bluesky-spark-master /spark/bin/spark-submit --packages org.postgresql:postgresql:42.7.3 /spark_jobs/content_mix_by_language.py
```

`--packages` downloads the PostgreSQL JDBC driver on the first run, so the container needs internet access.

## Checking the results

HDFS: open `http://localhost:9870`, then Utilities, Browse the file system, and go to `/data/bluesky/jetstream`.

PostgreSQL:

```
docker exec -it bluesky-postgres psql -U spark_user -d bluesky_db -c "SELECT * FROM posts_by_language ORDER BY post_count DESC LIMIT 10;"
```
