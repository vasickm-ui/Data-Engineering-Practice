"""
Bluesky Jetstream - real-time data research (phase I).

Connects to the public Jetstream WebSocket (no keys required), receives events
and prints raw JSON messages to stdout. Also stores them in a JSONL file.

Running:
    python ingestion/bluesky_stream.py                 # 50 messages, posts only
    python ingestion/bluesky_stream.py --limit 200
    python ingestion/bluesky_stream.py --all           # all event types
"""

import argparse
import asyncio
import json
from pathlib import Path

import websockets

JETSTREAM_URL = "wss://jetstream2.us-east.bsky.network/subscribe"
DEFAULT_COLLECTIONS = ["app.bsky.feed.post"]


def build_url(collections):
    if not collections:
        return JETSTREAM_URL
    query = "&".join(f"wantedCollections={c}" for c in collections)
    return f"{JETSTREAM_URL}?{query}"


async def stream(limit, collections, out_path):
    url = build_url(collections)
    out_path.parent.mkdir(parents=True, exist_ok=True)

    async with websockets.connect(url) as ws:
        with out_path.open("w", encoding="utf-8") as f:
            for _ in range(limit):
                raw = await ws.recv(decode=True)
                f.write(raw + "\n")
                print(raw)  # <-- OVO je jedina stvar koja ide u NiFi


def main():
    parser = argparse.ArgumentParser(description="Bluesky Jetstream explorer")
    parser.add_argument("--limit", type=int, default=50, help="number of messages to receive")
    parser.add_argument("--all", action="store_true", help="all event types, not just posts")
    parser.add_argument("--out", default="samples/bluesky_sample.jsonl", help="output JSONL file")
    args = parser.parse_args()

    collections = [] if args.all else DEFAULT_COLLECTIONS
    asyncio.run(stream(args.limit, collections, Path(args.out)))


if __name__ == "__main__":
    main()