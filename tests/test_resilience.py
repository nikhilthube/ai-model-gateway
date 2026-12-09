import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from gateway.cache import SemanticCache
from gateway.service import Exchange


def search_response(payload):
    return [1, b"cached-key", [b"payload", payload]]


@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [b"{broken", b"\xff", b"null", b'{"choices":[]}',
                                     b'{"choices":[{"message":{"content":null}}]}'])
async def test_bad_cache_entry_is_a_miss(payload):
    redis = SimpleNamespace(execute_command=AsyncMock(return_value=search_response(payload)))
    cache = SemanticCache(redis, SimpleNamespace(cache_threshold=0.92))
    assert await cache.get(("scope", b"vector")) is None


@pytest.mark.asyncio
async def test_valid_cache_entry_still_hits():
    expected = {"choices": [{"message": {"content": "demo"}}]}
    redis = SimpleNamespace(execute_command=AsyncMock(return_value=search_response(json.dumps(expected))))
    cache = SemanticCache(redis, SimpleNamespace(cache_threshold=0.92))
    assert await cache.get(("scope", b"vector")) == expected


@pytest.mark.asyncio
async def test_bad_cache_entry_reaches_provider_and_settles():
    redis = SimpleNamespace(execute_command=AsyncMock(return_value=search_response(b"broken")),
                            eval=AsyncMock(return_value=0))
    ledger = SimpleNamespace(authenticate=AsyncMock(return_value={"id": "demo", "rpm": 2}),
                             reserve=AsyncMock(return_value=True), dispatch=AsyncMock(),
                             settle=AsyncMock())
    config = SimpleNamespace(deadline=2, attempt_timeout=1, cache_threshold=0.92,
                             providers=[SimpleNamespace(name="primary")])
    cache = SemanticCache(redis, config)
    cache.prepare = MagicMock(return_value=("scope", b"vector"))
    cache.put = AsyncMock()
    result = {"choices": [{"message": {"content": "fresh"}, "finish_reason": "stop"}]}
    providers = SimpleNamespace(complete=AsyncMock(return_value=result))
    request = SimpleNamespace(model="gateway-chat", stream=False, quote=lambda _: 10)
    exchange = Exchange(ledger, cache, redis, providers, config, request, "demo", True)
    messages = []
    async def send(message):
        messages.append(message)
    await exchange.run({"type": "http"}, None, send)
    assert messages[0]["status"] == 200
    assert json.loads(messages[1]["body"])["choices"][0]["message"]["content"] == "fresh"
    providers.complete.assert_awaited_once()
    cache.put.assert_awaited_once()
    ledger.settle.assert_awaited_once_with(exchange.id)


@pytest.mark.asyncio
async def test_stream_chunks_keep_request_creation_timestamp():
    request = SimpleNamespace(model="gateway-chat")
    settings = SimpleNamespace(deadline=2)
    with patch("gateway.service.time.time", return_value=100):
        exchange = Exchange(None, None, None, None, settings, request, "demo", False)
    send = AsyncMock()
    with patch("gateway.service.time.time", side_effect=[101, 102]):
        await exchange.send_chunk(send, {"choices": [{"delta": {"content": "one"}}]})
        await exchange.send_chunk(send, {"choices": [{"delta": {"content": "two"}}]})
    chunks = [json.loads(call.args[0]["body"][6:]) for call in send.await_args_list]
    assert [chunk["created"] for chunk in chunks] == [100, 100]
    assert chunks[0]["id"] == chunks[1]["id"]
