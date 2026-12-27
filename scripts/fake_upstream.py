"""A stand-in provider for measurement: fixed latency, a scripted 429 storm.

It is deliberately dumb and deterministic so the gateway's own cost is what the
numbers show. Nothing here talks to a real provider.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import time

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

LATENCY_MS = float(os.environ.get("FAKE_LATENCY_MS", "20"))
STORM_AFTER = int(os.environ.get("FAKE_STORM_AFTER", "0"))     # 0 = storm starts immediately
STORM_COUNT = int(os.environ.get("FAKE_STORM_COUNT", "0"))     # number of 429s to emit
RETRY_AFTER = os.environ.get("FAKE_RETRY_AFTER", "0")

app = FastAPI(title="fake-upstream")
state = {"served": 0, "rate_limited": 0, "started": time.time()}


STREAM_CHUNKS = int(os.environ.get("FAKE_STREAM_CHUNKS", "8"))
STREAM_GAP_MS = float(os.environ.get("FAKE_STREAM_GAP_MS", "15"))


async def _stream(body: dict):
    """Server-sent events, one token every STREAM_GAP_MS, so TTFB is measurable."""
    from fastapi.responses import StreamingResponse

    async def events():
        for index in range(STREAM_CHUNKS):
            await asyncio.sleep(STREAM_GAP_MS / 1000.0)
            payload = {"choices": [{"delta": {"content": f"tok{index} "}}], "index": 0}
            yield f"data: {json.dumps(payload)}\n\n"
        yield "data: [DONE]\n\n"

    state["served"] += 1
    return StreamingResponse(events(), media_type="text/event-stream")


@app.get("/stats")
async def stats():
    return {**state, "uptime_s": round(time.time() - state["started"], 1)}


@app.post("/v1/chat/completions")
async def completions(request: Request):
    body = await request.json()
    if body.get("stream"):
        return await _stream(body)
    await asyncio.sleep(LATENCY_MS / 1000.0)
    total = state["served"] + state["rate_limited"]
    in_storm = total >= STORM_AFTER and state["rate_limited"] < STORM_COUNT
    if in_storm:
        state["rate_limited"] += 1
        return JSONResponse({"error": {"type": "rate_limit_exceeded"}}, status_code=429,
                            headers={"retry-after": RETRY_AFTER})
    state["served"] += 1
    digest = hashlib.sha256(json.dumps(body.get("messages", []), sort_keys=True).encode()).hexdigest()[:16]
    return {
        "id": f"chatcmpl-{state['served']}",
        "object": "chat.completion",
        "model": body.get("model", "fake"),
        "choices": [{"index": 0, "message": {"role": "assistant", "content": f"echo {digest}"},
                     "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
    }
