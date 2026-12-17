# fetch_to_hdfs_bronze

NiFi flow that fetches Bluesky posts over HTTP from the local Flask server (`ingestion/bluesky_stream.py`) and stores them in the HDFS bronze layer under `/data/bluesky/bronze`.

- Flow definition: `infrastructure/nifi/fetch_to_hdfs_bronze.json`
- Process group name: `Bluesky`

## Flow

```
InvokeHTTP -> MergeRecord -> PutHDFS

PublishKafka (not connected yet)
```

## Processors

**InvokeHTTP**
Sends a `GET` request to `http://host.docker.internal:8000/fetch/bsky.app` every 3 seconds. `host.docker.internal` lets the NiFi container reach the Flask server running on the host machine. The server returns the latest posts of the `bsky.app` account as JSON. The response body becomes a FlowFile on the `Response` relationship. All other relationships are auto-terminated.

**MergeRecord**
Merges the responses into larger files, so HDFS does not end up with many small files. It reads with `JsonTreeReader` and writes with `JsonRecordSetWriter`.

- Merge strategy: Bin-Packing Algorithm
- Bin size: minimum 10 MB, maximum 20 MB
- Records per bin: 1 to 200
- Max bin age: 30 min, so a file is written even if it does not reach 10 MB

**PutHDFS**
Writes the merged files to `/data/bluesky/bronze/dt=yyyy-MM-dd`, one folder per day. It uses `core-site.xml` and `hdfs-site.xml` from `/opt/nifi/hadoop-conf`. If a file with the same name already exists, the new content is appended.

**PublishKafka**
Configured to send messages to the `bluesky-events` topic through `Kafka3ConnectionService` (`kafka:29092`). It has no incoming connection yet and the connection service is disabled, so nothing is sent to Kafka at the moment.

## Requirements

- The Flask server must be running on the host: `python ingestion/bluesky_stream.py`
- The `JsonTreeReader` and `JsonRecordSetWriter` controller services must exist in the parent process group, since the flow references them as external services.

## Known issues

- Every request returns the same latest posts of one account, so the bronze layer contains many duplicates. They have to be removed during cleaning, for example by post `uri`.

## Flow screenshot

![fetch_to_hdfs_bronze flow](images/fetch_to_hdfs_bronze.png)
