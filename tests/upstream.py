"""Synthetic OpenAI and Anthropic wire fixtures."""
import asyncio
import json

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

app = FastAPI()


def event(payload, kind=None):
    label = f"event: {kind}\n" if kind else ""
    return f"{label}data: {json.dumps(payload)}\n\n"


@app.post("/openai/v1/chat/completions")
async def openai(request: Request):
    body = await request.json()
    prompt = body["messages"][-1]["content"]
    if prompt in {"degraded", "reject", "throttled"}:
        code = {"degraded": 503, "reject": 400, "throttled": 429}[prompt]
        return JSONResponse({"error": {"message": "synthetic error", "type": "fixture"}}, status_code=code,
                            headers={"Retry-After": "2"} if code == 429 else None)
    if not body.get("stream"):
        if prompt == "timeout":
            await asyncio.sleep(30)
        payload = {
            "id": "fixture-primary", "object": "chat.completion", "created": 1,
            "model": body["model"], "choices": [{"index": 0, "finish_reason": "stop",
                                               "message": {"role": "assistant", "content": "primary"}}],
        }
        if prompt != "missing usage":
            payload["usage"] = {"prompt_tokens": 10, "completion_tokens": 4, "total_tokens": 14}
        return payload

    def chunk(delta, finish=None):
        return event({"choices": [{"index": 0, "delta": delta, "finish_reason": finish}]})

    async def stream():
        yield chunk({"role": "assistant"})
        if prompt == "before":
            return
        yield chunk({"content": "primary"})
        if prompt == "cancel":
            await asyncio.sleep(30)
        if prompt == "after":
            return
        yield chunk({}, "stop")
        yield event({"choices": [], "usage": {"prompt_tokens": 10, "completion_tokens": 4, "total_tokens": 14}})
        yield "data: [DONE]\n\n"

    return StreamingResponse(stream(), media_type="text/event-stream")


@app.post("/anthropic/v1/messages")
async def anthropic(request: Request):
    body = await request.json()
    if not body.get("stream"):
        return {"id": "fixture-fallback", "type": "message", "role": "assistant", "model": body["model"],
                "content": [{"type": "text", "text": "fallback"}], "stop_reason": "end_turn",
                "usage": {"input_tokens": 12, "output_tokens": 3}}

    async def stream():
        yield event({"type": "message_start", "message": {"usage": {"input_tokens": 12}}}, "message_start")
        yield event({"type": "content_block_delta", "index": 0,
                     "delta": {"type": "text_delta", "text": "fallback"}}, "content_block_delta")
        yield event({"type": "message_delta", "delta": {"stop_reason": "end_turn"},
                     "usage": {"output_tokens": 3}}, "message_delta")
        yield event({"type": "message_stop"}, "message_stop")

    return StreamingResponse(stream(), media_type="text/event-stream")
