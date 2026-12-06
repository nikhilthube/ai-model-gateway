import asyncio
import hashlib
import os
import socket
import uuid
from contextlib import asynccontextmanager

import httpx
import pytest
import pytest_asyncio
import uvicorn

from gateway.app import create_app
from gateway.config import Provider, Settings
from gateway.request import Completion
from tests.upstream import app as upstream

pytestmark = pytest.mark.asyncio
DATABASE = os.getenv("TEST_DATABASE_URL")
REDIS = os.getenv("TEST_REDIS_URL")


@asynccontextmanager
async def serve(app):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        server = uvicorn.Server(uvicorn.Config(app, log_level="error", timeout_graceful_shutdown=1))
        task = asyncio.create_task(server.serve(sockets=[sock]))
        try:
            async with asyncio.timeout(10):
                while not server.started:
                    if task.done():
                        await task
                        raise RuntimeError("Server failed to start")
                    await asyncio.sleep(0.01)
            yield f"http://127.0.0.1:{sock.getsockname()[1]}"
        finally:
            server.should_exit = True
            await task


@pytest_asyncio.fixture
async def system():
    if not DATABASE or not REDIS:
        pytest.skip("Set TEST_DATABASE_URL and TEST_REDIS_URL or run the Compose test service")
    async with serve(upstream) as upstream_url:
        config = Settings(DATABASE, REDIS, (
            Provider("primary", "openai/gpt-4.1-mini", "fake", f"{upstream_url}/openai/v1", 400, 1600),
            Provider("fallback", "anthropic/claude-haiku-4-5", "fake", f"{upstream_url}/anthropic/v1/messages",
                     1000, 5000),
        ), deadline=6, attempt_timeout=2)
        app = create_app(config)
        async with serve(app) as url, httpx.AsyncClient(base_url=url, timeout=8, trust_env=False) as client:
            ledger, *_ = app.state.services
            yield client, ledger, config


async def key(ledger, budget=100_000_000, rpm=200):
    tenant, token, key_id = uuid.uuid4().hex, uuid.uuid4().hex, uuid.uuid4()
    await ledger.pool.execute("INSERT INTO tenants (id, budget, rpm) VALUES ($1, $2, $3)", tenant, budget, rpm)
    await ledger.pool.execute(
        "INSERT INTO api_keys (id, tenant, digest) VALUES ($1, $2, $3)",
        key_id, tenant, hashlib.sha256(token.encode()).digest(),
    )
    return tenant, {"Authorization": f"Bearer {token}"}, key_id


def body(prompt, stream=False):
    return {"model": "gateway-chat", "messages": [{"role": "user", "content": prompt}], "stream": stream}


async def post(client, token, prompt, stream=False):
    return await client.post("/v1/chat/completions", json=body(prompt, stream), headers=token)


async def accounting(ledger, request_id):
    async with asyncio.timeout(5):
        while True:
            row = await ledger.pool.fetchrow("SELECT * FROM requests WHERE id = $1", uuid.UUID(request_id))
            if row and row["settled_at"]:
                break
            await asyncio.sleep(0.01)
    attempts = await ledger.pool.fetch(
        "SELECT provider, ceiling, charged FROM attempts WHERE request_id = $1 ORDER BY provider",
        uuid.UUID(request_id),
    )
    return row, {a["provider"]: a for a in attempts}


async def test_primary_and_paid_usage(system):
    client, ledger, config = system
    _, token, _ = await key(ledger)
    response = await post(client, token, "healthy")
    assert response.status_code == 200
    assert response.json()["choices"][0]["message"]["content"] == "primary"
    row, attempts = await accounting(ledger, response.headers["x-request-id"])
    assert list(attempts) == ["primary"]
    assert row["charged"] == config.providers[0].cost(10, 4)


@pytest.mark.parametrize("prompt", ["degraded", "timeout", "throttled"])
async def test_nonstream_fallback(system, prompt):
    client, ledger, config = system
    _, token, _ = await key(ledger)
    response = await post(client, token, prompt)
    assert response.status_code == 200, response.text
    assert response.json()["choices"][0]["message"]["content"] == "fallback"
    row, attempts = await accounting(ledger, response.headers["x-request-id"])
    primary_charge = 0 if prompt == "throttled" else attempts["primary"]["ceiling"]
    assert row["charged"] == primary_charge + config.providers[1].cost(12, 3)


async def test_stream_does_not_switch_after_first_content(system):
    client, ledger, _ = system
    _, token, _ = await key(ledger)
    response = await post(client, token, "after", True)
    assert response.status_code == 200
    assert '"content":"primary"' in response.text
    assert "upstream_stream_interrupted" in response.text
    assert "[DONE]" not in response.text
    row, attempts = await accounting(ledger, response.headers["x-request-id"])
    assert list(attempts) == ["primary"]
    assert row["charged"] == attempts["primary"]["ceiling"]


async def test_stream_switches_before_first_content(system):
    client, ledger, config = system
    _, token, _ = await key(ledger)
    response = await post(client, token, "before", True)
    assert response.status_code == 200
    assert '"content":"fallback"' in response.text
    assert '"content":"primary"' not in response.text
    assert "data: [DONE]" in response.text
    row, attempts = await accounting(ledger, response.headers["x-request-id"])
    assert row["charged"] == attempts["primary"]["ceiling"] + config.providers[1].cost(12, 3)


async def test_stream_primary_finishes_with_measured_usage(system):
    client, ledger, config = system
    _, token, _ = await key(ledger)
    response = await post(client, token, "healthy", True)
    assert response.status_code == 200
    assert response.headers["server-timing"].startswith("first-content;dur=")
    assert '"content":"primary"' in response.text
    assert response.text.endswith("data: [DONE]\n\n")
    row, attempts = await accounting(ledger, response.headers["x-request-id"])
    assert list(attempts) == ["primary"]
    assert row["charged"] == config.providers[0].cost(10, 4)


async def test_provider_rejection_does_not_fail_over(system):
    client, ledger, _ = system
    _, token, _ = await key(ledger)
    response = await post(client, token, "reject")
    assert response.status_code == 400
    row, attempts = await accounting(ledger, response.headers["x-request-id"])
    assert list(attempts) == ["primary"]
    assert row["charged"] == 0


async def test_stream_disconnect_settles_only_dispatched_attempt(system):
    client, ledger, _ = system
    _, token, _ = await key(ledger)
    async with client.stream("POST", "/v1/chat/completions", json=body("cancel", True), headers=token) as response:
        assert response.status_code == 200
        line = await anext(response.aiter_lines())
        assert '"content":"primary"' in line
        request_id = response.headers["x-request-id"]
    row, attempts = await accounting(ledger, request_id)
    assert list(attempts) == ["primary"]
    assert row["charged"] == attempts["primary"]["ceiling"]


async def test_missing_usage_and_idempotent_settlement(system):
    client, ledger, _ = system
    tenant, token, _ = await key(ledger)
    response = await post(client, token, "missing usage")
    identifier = response.headers["x-request-id"]
    row, attempts = await accounting(ledger, identifier)
    await asyncio.gather(*(ledger.settle(uuid.UUID(identifier)) for _ in range(5)))
    balance = await ledger.pool.fetchrow("SELECT spent, reserved FROM tenants WHERE id = $1", tenant)
    assert row["charged"] == attempts["primary"]["ceiling"]
    assert tuple(balance) == (row["charged"], 0)


async def test_concurrent_reservations_do_not_overcommit(system):
    _, ledger, _ = system
    tenant, _, _ = await key(ledger, budget=100)
    requests = [uuid.uuid4() for _ in range(15)]
    results = await asyncio.gather(*(ledger.reserve(identifier, tenant, 100) for identifier in requests))
    assert sum(results) == 1
    assert await ledger.pool.fetchval("SELECT reserved FROM tenants WHERE id = $1", tenant) == 100
    await ledger.settle(requests[results.index(True)])


async def test_stale_reservation_recovers_only_dispatched_spend(system):
    _, ledger, _ = system
    tenant, _, _ = await key(ledger, budget=100)
    identifier = uuid.uuid4()
    assert await ledger.reserve(identifier, tenant, 100)
    await ledger.dispatch(identifier, "primary", 20)
    await ledger.pool.execute(
        "UPDATE requests SET created_at = clock_timestamp() - interval '6 minutes' WHERE id = $1", identifier,
    )
    await asyncio.gather(ledger.recover(), ledger.recover())
    row, _ = await accounting(ledger, str(identifier))
    balance = await ledger.pool.fetchrow("SELECT spent, reserved FROM tenants WHERE id = $1", tenant)
    assert row["charged"] == 20
    assert tuple(balance) == (20, 0)


async def test_key_revocation_and_rate_limit(system):
    client, ledger, _ = system
    _, token, identifier = await key(ledger, rpm=1)
    assert (await post(client, token, "healthy")).status_code == 200
    rejected = await post(client, token, "healthy")
    assert rejected.status_code == 429
    assert 1 <= int(rejected.headers["retry-after"]) <= 60
    await ledger.pool.execute("UPDATE api_keys SET revoked = true WHERE id = $1", identifier)
    assert (await post(client, token, "healthy")).status_code == 401


async def test_cache_hit_is_tenant_and_settings_scoped(system):
    client, ledger, _ = system
    _, first_key, _ = await key(ledger)
    _, second_key, _ = await key(ledger)
    first_key["X-Semantic-Cache"] = second_key["X-Semantic-Cache"] = "allow"
    first = await post(client, first_key, "Explain DNS briefly")
    assert first.status_code == 200
    assert first.headers["x-cache"] == "MISS"
    hit = await post(client, first_key, "Describe DNS briefly")
    assert hit.headers["x-cache"] == "HIT"
    assert hit.json()["usage"]["total_tokens"] == 0
    assert (await post(client, second_key, "Describe DNS briefly")).headers["x-cache"] == "MISS"
    changed = await client.post("/v1/chat/completions", headers=first_key,
                                json={**body("Explain DNS briefly"), "max_tokens": 32})
    assert changed.headers["x-cache"] == "MISS"


async def test_budget_rejection_precedes_dispatch(system):
    client, ledger, config = system
    budget = sum(Completion.model_validate(body("healthy")).quote(p) for p in config.providers) - 1
    _, token, _ = await key(ledger, budget)
    response = await post(client, token, "healthy")
    assert response.status_code == 402
    assert await ledger.pool.fetchval("SELECT 1 FROM requests WHERE id = $1",
                                      uuid.UUID(response.headers["x-request-id"])) is None
