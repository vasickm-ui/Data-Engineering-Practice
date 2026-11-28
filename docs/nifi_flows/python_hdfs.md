# python_hdfs

NiFi flow that runs the `ingestion/bluesky_stream.py` script and stores the received Bluesky events in HDFS under `/data/bluesky/raw`.

## Flow

```
GenerateFlowFile -> ExecuteStreamCommand -> SplitText -> MergeRecord -> PutHDFS
```

## Processors

**GenerateFlowFile**
Creates an empty FlowFile on a schedule. It only triggers the next processor, since ExecuteStreamCommand needs an incoming connection to run.

**ExecuteStreamCommand**
Runs `python3 /opt/nifi/nifi-current/input/bluesky_stream.py`. The `ingestion` folder is mounted into the NiFi container as `input`. The script connects to Bluesky Jetstream, receives a fixed number of posts and prints each one as raw JSON on a separate line. The script output becomes a FlowFile on the `output stream` relationship.

**SplitText**
Splits the output into one FlowFile per line, so each FlowFile holds one Bluesky event.

**MergeRecord**
Merges single events back into larger files, so HDFS does not end up with many small files.

**PutHDFS**
Writes the merged files to `/data/bluesky/raw`. It uses `core-site.xml` and `hdfs-site.xml` from `/opt/nifi/hadoop-conf`.

## Requirements

- The `websockets` Python library must be installed in the NiFi container.
- The HDFS directory `/data/bluesky/raw` must be writable by the NiFi user.
