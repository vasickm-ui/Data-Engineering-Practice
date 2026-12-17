# -*- coding: utf-8 -*-
from flask import Flask, Response
import requests

app = Flask(__name__)

BLUESKY_API = "https://public.api.bsky.app/xrpc/app.bsky.feed.getAuthorFeed"

@app.route("/fetch/<actor>", methods=["GET"])
def fetch(actor: str):
    resp = requests.get(BLUESKY_API, params={"actor": actor}, timeout=30)
    resp.raise_for_status()
    return Response(resp.content, mimetype="application/json")

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8000)