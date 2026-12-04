# clean_data.py

Spark batch job that cleans the raw Bluesky data in HDFS. It keeps only new posts that contain text, reduces each event to a few flat columns and writes the result to a separate HDFS folder.

- Script: `spark_jobs/clean_data.py`
- Input: `hdfs://namenode:9000/data/bluesky/raw/*` (raw JSON written by the NiFi flow)
- Output: `hdfs://namenode:9000/data/bluesky/cleaned/` (JSON)

## Steps

1. **Spark session.** Creates a session named `BlueskyDataCleaning` and connects to the cluster at `spark://spark-master:7077`. The master distributes the work to the worker.
2. **Read.** Reads all raw files as JSON. Spark infers the schema from the data (see the input schema in [sources.md](../data/sources.md)).
3. **Filter.** Keeps only rows where all of the following are true:
   - `commit.collection` is `app.bsky.feed.post`, so likes, follows and other events are dropped
   - `commit.operation` is `create`, so deletions are dropped
   - `commit.record.text` is not null and not empty, so image-only posts are dropped
4. **Select.** Drops all other columns and flattens the nested structure.
5. **Count.** Prints the number of cleaned posts. This is the first action in the job, so Spark only reads and filters the data at this point.
6. **Write.** Writes the result to the `cleaned` folder in `overwrite` mode, which replaces the previous output. Spark writes a folder of `part-*.json` files, one per partition.
7. **Stop.** Closes the session and releases cluster resources.

## Output schema

| Column | Source field | Type | Description |
|---|---|---|---|
| `user_did` | `did` | string | ID of the post author |
| `text` | `commit.record.text` | string | post text |
| `language` | `commit.record.langs[0]` | string | first language tag of the post |
| `created_at` | `commit.record.createdAt` | string | creation time set by the client |
| `time_us` | `time_us` | long | time the event reached Jetstream, in microseconds |

## Running

The `spark_jobs` folder is mounted into the Spark containers as `/spark_jobs`:

```
docker exec -it bluesky-spark-master /spark/bin/spark-submit /spark_jobs/clean_data.py
```

The result can be checked in the HDFS web UI (`http://localhost:9870`, Utilities, Browse the file system) under `/data/bluesky/cleaned`.

## Limitations

- Every run reads all raw data and rewrites the whole output folder.
- `language` is null for posts without a language tag.
- `created_at` is kept as a string. Its format is not consistent across clients, so it has to be converted to a timestamp before time-based aggregation.
