# py_hdfs_kafka

NiFi flow that runs the `ingestion/bluesky_stream.py` script and sends the received Bluesky events two ways: to Kafka for streaming processing and to HDFS under `/data/bluesky/raw` for batch processing.

## Flow

```
GenerateFlowFile -> ExecuteStreamCommand -> SplitText -> PublishKafka
                                                     \-> MergeRecord -> PutHDFS
```

The `splits` relationship of SplitText is connected to both branches, so every event goes to Kafka and to HDFS.

## Processors

**GenerateFlowFile**
Creates an empty FlowFile on a schedule. It only triggers the next processor, since ExecuteStreamCommand needs an incoming connection to run.

**ExecuteStreamCommand**
Runs `python3 /opt/nifi/nifi-current/input/bluesky_stream.py`. The `ingestion` folder is mounted into the NiFi container as `input`. The script connects to Bluesky Jetstream, receives a fixed number of posts and prints each one as raw JSON on a separate line. The script output becomes a FlowFile on the `output stream` relationship.

**SplitText**
Splits the output into one FlowFile per line, so each FlowFile holds one Bluesky event.

**PublishKafka**
Sends each event as a separate Kafka message to the `bluesky-posts` topic. It uses a `Kafka3ConnectionService` with bootstrap servers set to `kafka:29092`, the internal listener for containers in the Docker network. Messages in this topic are the input for the streaming processing phase.

**MergeRecord**
Merges single events back into larger files, so HDFS does not end up with many small files.

**PutHDFS**
Writes the merged files to `/data/bluesky/raw`. It uses `core-site.xml` and `hdfs-site.xml` from `/opt/nifi/hadoop-conf`.

## Requirements

- The `websockets` Python library must be installed in the NiFi container.
- The HDFS directory `/data/bluesky/raw` must be writable by the NiFi user.
- The `bluesky-posts` topic must exist in Kafka, or topic auto-creation must be enabled.

## Checking the output

Kafka:

```
docker exec -it bluesky-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic bluesky-posts
```

HDFS: open `http://localhost:9870`, then Utilities, Browse the file system, and go to `/data/bluesky/raw`.
