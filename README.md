# AI Model Gateway

A FastAPI gateway for text chat completions with an OpenAI primary and Anthropic fallback. It supports streamed responses, tenant API keys, rate and budget limits, opt-in semantic caching, and a Prometheus/Grafana dashboard.

## Run locally

Requires Docker with Compose. The demo uses deterministic upstream HTTP fixtures and needs no provider credentials.

```sh
cp .env.example .env
docker compose --profile demo up --build -d
docker compose exec gateway python -m gateway.admin tenant demo --budget 100000000000 --rpm 6000
docker compose exec gateway python -m gateway.admin issue demo
read -rs GATEWAY_KEY
export GATEWAY_KEY
```

Paste the issued gateway key after `read`. The budget is in nanodollars, so `100000000000` is $100 of gateway-accounted spend.

```sh
curl -fsS http://localhost:3000/healthz
curl -fsSN http://localhost:3000/v1/chat/completions \
  -H "Authorization: Bearer $GATEWAY_KEY" -H 'Content-Type: application/json' \
  -d '{"model":"gateway-chat","messages":[{"role":"user","content":"Explain DNS briefly"}],"stream":true}'
```

FastAPI docs are at [localhost:3000/docs](http://localhost:3000/docs) and Grafana is at [localhost:3001](http://localhost:3001) with user `admin` and local default password `gateway-local`. Set `GRAFANA_ADMIN_PASSWORD` to override it. The default Compose services are for local development. The gateway and Grafana bind to loopback, and PostgreSQL and Redis are internal to the Compose network.

### Tenant and key controls

```sh
docker compose exec gateway python -m gateway.admin tenant TENANT --budget NANODOLLARS --rpm REQUESTS_PER_MINUTE
docker compose exec gateway python -m gateway.admin issue TENANT
docker compose exec gateway python -m gateway.admin revoke KEY_ID
docker compose exec gateway python -m gateway.admin recover
```

Creating or updating a tenant sets its lifetime spend limit and per-minute quota. Issuing a key prints its secret once. Revocation blocks subsequent requests. Requests already admitted can finish.

### Cache and streaming

Set `X-Semantic-Cache: allow` for opt-in cache evaluation on non-streaming requests. Requests must have one user message, zero temperature, and match the demo cache’s supported intent and topic scope. The cache uses local synonym-normalized features and Redis vector search. Inspect the `X-Cache` response header for `HIT`, `MISS` or `BYPASS`.

A healthy stream ends with `data: [DONE]`. If a provider fails after emitting content, the gateway sends an SSE JSON error frame and ends the response. Clients should treat an error frame or EOF without `[DONE]` as an incomplete response.

## Verification

```sh
docker compose --profile test run --rm --build tests
docker compose --profile test run --rm tests python -m bench.cache_eval
PROFILE=healthy docker compose --profile load run --rm k6
PROFILE=degraded docker compose --profile load run --rm k6
```

The k6 scenarios expect the demo upstreams and the exported gateway key. Run against an isolated demo tenant with enough spend and request quota. See [measured results](docs/results.md) and the [request state machine](docs/design.md).

For live smoke tests, configure `OPENAI_API_KEY` and `ANTHROPIC_API_KEY`, remove the demo API base overrides and start the gateway with `docker compose up --build -d`. The optional smoke script calls both providers directly through the same adapters and can incur model charges.

```sh
docker compose --profile test run --rm \
  -e OPENAI_API_KEY -e ANTHROPIC_API_KEY tests python -m bench.live_smoke
```
