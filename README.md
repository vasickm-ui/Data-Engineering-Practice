# Data Engineering Practice

Data Engineering training project covering the full pipeline: data source access, ingestion, batch processing, streaming processing and presentation.
The data source is the Bluesky Jetstream, a public WebSocket stream that delivers real-time JSON events (posts, likes, reposts, follows) without requiring API keys.
Each phase document describes the components used, how to run them and the structure of the data at that stage of the pipeline.

## Documentation

- [Data sources](docs/data/sources.md)
- [Phase I - Data source access](docs/phase1.md)
- [Docker Compose infrastructure](docs/docker/docker-compose.md)
- [NiFi flow: fetch_to_hdfs_bronze](docs/nifi_flows/fetch_to_hdfs_bronze.md)
- [Spark job: clean_data](docs/spark_jobs/clean_data.md)
