# AI Model Gateway

One API for OpenAI and Anthropic. Send chat requests to the gateway and it tries OpenAI first. If OpenAI is unavailable before a response starts, the gateway can retry with Anthropic.

## What it does

- Streams responses as the model generates them.
- Gives each tenant its own API keys, request limit, and spending limit.
- Can reuse answers for similar prompts when caching is enabled.
- Tracks latency, errors, and provider switches with Prometheus and Grafana.

## Try it locally

You need Docker with Compose. The demo uses simulated providers, so you can run it without an OpenAI or Anthropic key.

**1. Start the demo**

```bash
cp .env.example .env
docker compose --profile demo up --build -d
```

**2. Create a demo API key**

```bash
docker compose exec gateway python -m gateway.admin tenant demo --budget 100000000000 --rpm 6000
docker compose exec gateway python -m gateway.admin issue demo
```

This sets a demo spending limit of $100 and a limit of 6,000 requests per minute. Copy the key printed by the second command. Paste it when prompted below.

```bash
read -rsp "Gateway API key: " GATEWAY_KEY
printf '\n'
export GATEWAY_KEY
```

**3. Send a chat request**

```bash
curl -fsS http://localhost:3000/v1/chat/completions \
  -H "Authorization: Bearer $GATEWAY_KEY" \
  -H "Content-Type: application/json" \
  -d '{"model":"gateway-chat","messages":[{"role":"user","content":"What is DNS?"}]}'
```

Add `"stream": true` to the JSON body and use `curl -fsSN` to see a streamed response. You can also try the API in [Swagger UI](http://localhost:3000/docs).

[Grafana](http://localhost:3001) shows gateway metrics. For the local demo, use `admin` and `gateway-local`. Set `GRAFANA_ADMIN_PASSWORD` to choose a different password.

## Run the checks

```bash
docker compose --profile test run --rm --build tests
docker compose --profile test run --rm tests python -m bench.cache_eval
```

With the demo running and `GATEWAY_KEY` exported, you can test normal traffic and a simulated OpenAI outage.

```bash
PROFILE=healthy docker compose --profile load run --rm k6
PROFILE=degraded docker compose --profile load run --rm k6
```

See [test and benchmark results](docs/results.md) and [how routing, budgets, and caching work](docs/design.md).

<details>
<summary>Manage keys, try caching, or connect real providers</summary>

Issue another key with `python -m gateway.admin issue TENANT` or revoke one with `python -m gateway.admin revoke KEY_ID`. Run these commands inside the gateway container with `docker compose exec gateway`. Budget values are in nanodollars, with 1,000,000,000 equal to $1.

To try caching, add `X-Semantic-Cache: allow` to a non-streaming request and send an eligible prompt such as “Explain DNS briefly.” Then try “Describe DNS briefly” with the same key and settings. Check the `X-Cache` response header for a hit. Only a small set of demo topics and prompt types are eligible.

A complete stream ends with `data: [DONE]`. Treat an error frame or a stream that closes before that marker as an incomplete response.

For real providers, set `OPENAI_API_KEY` and `ANTHROPIC_API_KEY` in `.env`, remove `PRIMARY_API_BASE` and `FALLBACK_API_BASE`, then run `docker compose up --build -d`. To run the optional live smoke tests, export both keys in your shell first. These requests can incur provider charges.

```bash
docker compose --profile test run --rm --build \
  -e OPENAI_API_KEY -e ANTHROPIC_API_KEY tests python -m bench.live_smoke
```

</details>
