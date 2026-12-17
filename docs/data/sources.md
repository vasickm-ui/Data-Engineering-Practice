# Data Sources

## Bluesky Jetstream

- **Endpoint:** `wss://jetstream2.us-east.bsky.network/subscribe`
- **Type:** public WebSocket stream, real-time JSON events, no API keys required
- **Content:** posts, likes, reposts, follows and blocks from the Bluesky social network
- **Filtering:** the `wantedCollections` query parameter selects event types (e.g. `app.bsky.feed.post`)

## Bluesky public API

- **Endpoint:** `https://public.api.bsky.app/xrpc/app.bsky.feed.getAuthorFeed`
- **Type:** public HTTP REST API, JSON responses, no API keys required
- **Content:** the latest posts of one user (`actor`, given as a handle or DID)

## `ingestion/bluesky_stream.py`

A small Flask HTTP server that forwards requests to the Bluesky public API. A `GET` request to `/fetch/<actor>` calls `getAuthorFeed` for that user and returns the API response unchanged, as JSON. The server listens on port 8000.

```
python ingestion/bluesky_stream.py
curl http://localhost:8000/fetch/bsky.app
```

Requires the `flask` and `requests` Python libraries.

## Input data schema

This is the schema of the input data, as read by Spark (`df.printSchema()`) from the raw files in HDFS:

```
root
 |-- commit: struct (nullable = true)
 |    |-- cid: string (nullable = true)
 |    |-- collection: string (nullable = true)
 |    |-- operation: string (nullable = true)
 |    |-- record: struct (nullable = true)
 |    |    |-- $type: string (nullable = true)
 |    |    |-- bridgyOriginalText: string (nullable = true)
 |    |    |-- bridgyOriginalUrl: string (nullable = true)
 |    |    |-- community.lexicon.meta.links: struct (nullable = true)
 |    |    |    |-- $type: string (nullable = true)
 |    |    |    |-- links: array (nullable = true)
 |    |    |    |    |-- element: struct (containsNull = true)
 |    |    |    |    |    |-- href: string (nullable = true)
 |    |    |    |    |    |-- mediaType: string (nullable = true)
 |    |    |    |    |    |-- rel: string (nullable = true)
 |    |    |-- createdAt: string (nullable = true)
 |    |    |-- embed: struct (nullable = true)
 |    |    |    |-- $type: string (nullable = true)
 |    |    |    |-- external: struct (nullable = true)
 |    |    |    |    |-- $type: string (nullable = true)
 |    |    |    |    |-- description: string (nullable = true)
 |    |    |    |    |-- thumb: struct (nullable = true)
 |    |    |    |    |    |-- $type: string (nullable = true)
 |    |    |    |    |    |-- mimeType: string (nullable = true)
 |    |    |    |    |    |-- ref: struct (nullable = true)
 |    |    |    |    |    |    |-- $link: string (nullable = true)
 |    |    |    |    |    |-- size: long (nullable = true)
 |    |    |    |    |-- title: string (nullable = true)
 |    |    |    |    |-- uri: string (nullable = true)
 |    |    |    |-- images: array (nullable = true)
 |    |    |    |    |-- element: struct (containsNull = true)
 |    |    |    |    |    |-- alt: string (nullable = true)
 |    |    |    |    |    |-- aspectRatio: struct (nullable = true)
 |    |    |    |    |    |    |-- height: long (nullable = true)
 |    |    |    |    |    |    |-- width: long (nullable = true)
 |    |    |    |    |    |-- image: struct (nullable = true)
 |    |    |    |    |    |    |-- $type: string (nullable = true)
 |    |    |    |    |    |    |-- mimeType: string (nullable = true)
 |    |    |    |    |    |    |-- ref: struct (nullable = true)
 |    |    |    |    |    |    |    |-- $link: string (nullable = true)
 |    |    |    |    |    |    |-- size: long (nullable = true)
 |    |    |    |-- media: struct (nullable = true)
 |    |    |    |    |-- $type: string (nullable = true)
 |    |    |    |    |-- external: struct (nullable = true)
 |    |    |    |    |    |-- description: string (nullable = true)
 |    |    |    |    |    |-- thumb: struct (nullable = true)
 |    |    |    |    |    |    |-- $type: string (nullable = true)
 |    |    |    |    |    |    |-- mimeType: string (nullable = true)
 |    |    |    |    |    |    |-- ref: struct (nullable = true)
 |    |    |    |    |    |    |    |-- $link: string (nullable = true)
 |    |    |    |    |    |    |-- size: long (nullable = true)
 |    |    |    |    |    |-- title: string (nullable = true)
 |    |    |    |    |    |-- uri: string (nullable = true)
 |    |    |    |-- record: struct (nullable = true)
 |    |    |    |    |-- $type: string (nullable = true)
 |    |    |    |    |-- cid: string (nullable = true)
 |    |    |    |    |-- record: struct (nullable = true)
 |    |    |    |    |    |-- cid: string (nullable = true)
 |    |    |    |    |    |-- uri: string (nullable = true)
 |    |    |    |    |-- uri: string (nullable = true)
 |    |    |    |-- video: struct (nullable = true)
 |    |    |    |    |-- $type: string (nullable = true)
 |    |    |    |    |-- mimeType: string (nullable = true)
 |    |    |    |    |-- ref: struct (nullable = true)
 |    |    |    |    |    |-- $link: string (nullable = true)
 |    |    |    |    |-- size: long (nullable = true)
 |    |    |-- facets: array (nullable = true)
 |    |    |    |-- element: struct (containsNull = true)
 |    |    |    |    |-- $type: string (nullable = true)
 |    |    |    |    |-- features: array (nullable = true)
 |    |    |    |    |    |-- element: struct (containsNull = true)
 |    |    |    |    |    |    |-- $type: string (nullable = true)
 |    |    |    |    |    |    |-- did: string (nullable = true)
 |    |    |    |    |    |    |-- tag: string (nullable = true)
 |    |    |    |    |    |    |-- uri: string (nullable = true)
 |    |    |    |    |-- index: struct (nullable = true)
 |    |    |    |    |    |-- byteEnd: long (nullable = true)
 |    |    |    |    |    |-- byteStart: long (nullable = true)
 |    |    |-- langs: array (nullable = true)
 |    |    |    |-- element: string (containsNull = true)
 |    |    |-- reply: struct (nullable = true)
 |    |    |    |-- parent: struct (nullable = true)
 |    |    |    |    |-- cid: string (nullable = true)
 |    |    |    |    |-- uri: string (nullable = true)
 |    |    |    |-- root: struct (nullable = true)
 |    |    |    |    |-- cid: string (nullable = true)
 |    |    |    |    |-- uri: string (nullable = true)
 |    |    |-- text: string (nullable = true)
 |    |-- rev: string (nullable = true)
 |    |-- rkey: string (nullable = true)
 |-- cursor: long (nullable = true)
 |-- did: string (nullable = true)
 |-- identity: struct (nullable = true)
 |    |-- did: string (nullable = true)
 |    |-- seq: long (nullable = true)
 |    |-- time: string (nullable = true)
 |-- kind: string (nullable = true)
 |-- time_us: long (nullable = true)
```
