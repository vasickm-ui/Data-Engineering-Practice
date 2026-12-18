import argparse, asyncio, requests
import websockets

JETSTREAM_URL = "wss://jetstream2.us-east.bsky.network/subscribe"
NIFI_URL = "http://localhost:8001/jetstream"
DEFAULT_COLLECTIONS = ["app.bsky.feed.post"]
BATCH_SIZE = 500

def build_url(collections):
    if not collections:
        return JETSTREAM_URL
    query = "&".join(f"wantedCollections={c}" for c in collections)
    return f"{JETSTREAM_URL}?{query}"

async def stream(collections):
    url = build_url(collections)
    batch = []

    async with websockets.connect(url) as ws:
        async for raw in ws:
            batch.append(raw)
            if len(batch) >= BATCH_SIZE:
                payload = "\n".join(batch) + "\n"
                try:
                    r = requests.post(NIFI_URL, data=payload.encode("utf-8"), timeout=120)
                    r.raise_for_status()
                    print(f"Sent {len(batch)} events", flush=True)
                except Exception as e:
                    print(f"Send error: {e}", flush=True)
                batch = []

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--all", action="store_true")
    args = parser.parse_args()
    collections = [] if args.all else DEFAULT_COLLECTIONS
    asyncio.run(stream(collections))

if __name__ == "__main__":
    main()