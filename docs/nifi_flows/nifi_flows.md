# NiFi flows

Flow definitions are stored in `infrastructure/nifi/`.

## fetch_to_hdfs_bronze

NiFi flow that fetches Bluesky posts over HTTP from the local Flask server (`ingestion/bluesky_stream.py`) and stores them in the HDFS bronze layer under `/data/bluesky/bronze`.

- Flow definition: `infrastructure/nifi/fetch_to_hdfs_bronze.json`
- Process group name: `Bluesky`

### Flow

```
InvokeHTTP -> MergeRecord -> PutHDFS

PublishKafka (not connected yet)
```

### Processors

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

### Requirements

- The Flask server must be running on the host: `python ingestion/bluesky_stream.py`
- The `JsonTreeReader` and `JsonRecordSetWriter` controller services must exist in the parent process group, since the flow references them as external services.

### Known issues

- Every request returns the same latest posts of one account, so the bronze layer contains many duplicates. They have to be removed during cleaning, for example by post `uri`.

### Flow screenshot

![fetch_to_hdfs_bronze flow](images/fetch_to_hdfs_bronze.png)

## jetstream_flow

NiFi flow that receives real-time Bluesky events from Jetstream and stores them in HDFS. Unlike `fetch_to_hdfs_bronze`, NiFi does not pull the data. The `ingestion/jetstream.py` script pushes it to NiFi over HTTP.

### How the data arrives

`ingestion/jetstream.py` runs on the host machine:

1. Connects to the Jetstream WebSocket (`wss://jetstream2.us-east.bsky.network/subscribe`). By default it subscribes only to posts (`app.bsky.feed.post`), and with `--all` it receives all event types.
2. Collects events into a batch of 500.
3. Sends each batch as one `POST` request to `http://localhost:8001/jetstream`, with one JSON event per line (JSONL).
4. Keeps running and repeats this for as long as the stream is open. A failed request is printed and that batch is skipped.

Port 8001 on the host is mapped to port 8000 in the NiFi container (`docker-compose.yml`), where ListenHTTP is listening.

```
python ingestion/jetstream.py
python ingestion/jetstream.py --all
```

### Flow

```
jetstream.py -> ListenHTTP -> MergeContent -> PutHDFS
```

### Processors

**ListenHTTP**
Runs an HTTP server inside NiFi on port 8000 with the base path `jetstream`. Every `POST` request from the script becomes one FlowFile on the `success` relationship, holding a batch of 500 events.

**MergeContent**
Merges several batches into larger files before they are written to HDFS. Since every batch already ends with a newline, the merged file is still valid JSONL, which Spark can read directly.

**PutHDFS**
Writes the merged files to HDFS. It uses `core-site.xml` and `hdfs-site.xml` from `/opt/nifi/hadoop-conf`.

### Requirements

- Port `8001:8000` must be published for the NiFi service in `docker-compose.yml`.
- The `websockets` and `requests` Python libraries must be installed on the host.
- The flow must be running before the script starts, otherwise the first batches are rejected and lost.

### Flow screenshot

![jetstream flow](images/jetstream_flow.png)
