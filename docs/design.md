# Request lifecycle and guarantees

The gateway offers one logical model, `gateway-chat`. OpenAI is the preferred route, and Anthropic is the alternate. The route is evaluated per request using the primary attempt’s result. There are at most two attempts, with a default 12-second request deadline and a 5-second maximum per attempt. The request deadline starts after FastAPI parses the body. Cleanup has a separate bounded database operation allowance.

```mermaid
stateDiagram-v2
    [*] --> Authenticate
    Authenticate --> RateLimit
    RateLimit --> CacheLookup
    CacheLookup --> Respond: cache hit
    CacheLookup --> Reserve: cache miss or bypass
    Reserve --> DispatchPrimary
    DispatchPrimary --> DispatchFallback: retryable failure before content
    DispatchPrimary --> StreamCommitted: first content
    DispatchFallback --> StreamCommitted: first content
    DispatchPrimary --> Respond: non-stream or terminal error
    DispatchFallback --> Respond: non-stream or terminal error
    StreamCommitted --> Respond: upstream terminal marker or interruption
    Respond --> Settle
    Settle --> [*]
```

A cancellation can interrupt any state. After a reservation starts, settlement also runs on cancellation. Recovery periodically settles requests older than five minutes, which is beyond the maximum supported request deadline.

| Provider signal | Before first content | After first content | Ledger treatment |
| --- | --- | --- | --- |
| Success with usage | Return result | Send completion and `[DONE]` | Charge recorded tokens × configured rates |
| Success lacking usage | Return result | End normally if terminal marker arrived | Charge that attempt’s reserved ceiling |
| 429 | Try fallback immediately if time remains | End interrupted | Known rejection treated as zero |
| 408, 5xx, timeout or malformed response | Try fallback if time remains | End interrupted | Unknown charges use the reserved ceiling |
| Connection failure in native SSE adapter | Try fallback if time remains | End interrupted | Connection establishment failures treated as zero |
| Other upstream 4xx | Return a sanitized error | End interrupted | Explicit rejection codes listed in `providers.py` are treated as zero |
| EOF without terminal marker | Try fallback if time remains | Send SSE error and no `[DONE]` | Unknown charges use the reserved ceiling |
| Client disconnect | Cancel exchange | Close upstream and settle | Charge only dispatched attempts, using observed usage or the ceiling |

An exhausted provider rate limit is surfaced as HTTP 503 with numeric `Retry-After` when present. Tenant rate limits are HTTP 429 with the seconds remaining in the minute. Other upstream details are kept out of gateway errors. An upstream role-only frame never commits the downstream stream.

## Accounting

1. The rate limiter uses Redis server time and Lua to atomically enforce a UTC-aligned minute window. A Redis failure blocks further dispatch.
2. One guarded PostgreSQL update reserves both attempt estimates. Concurrent admissions serialize on the tenant row. A cached result has zero provider spend and still consumes the request quota.
3. The gateway durably marks an attempt before sending it. A crash between this write and sending can therefore generate a conservative charge. Provider usage is recorded once per attempt when available.
4. Settlement locks the request row, releases the whole reservation and adds the sum of charges in the same transaction. Repeating settlement cannot double-charge. An unknown started attempt is priced at its reserved ceiling, while undispatched attempts cost zero.

Admission is bounded by the estimate. Actual provider usage can exceed the estimate or differ from the configured list rate. When reported usage exceeds the estimate, the ledger records it and subsequent admissions stop once the budget is exhausted. For invoice-grade budgets the provider’s metering and price schedule would need an independent reconciliation. The database ledger here is an internal spend control.

## Cache controls and scope

The cache requires caller opt-in, one user message, zero temperature, and a supported English intent/topic combination. Negation, conjunctions, directions such as “before,” digits, and non-ASCII prompts bypass lookup. Scope includes tenant, model and provider model configuration, max tokens, the threshold, and a prompt intent/topic guard. Vectors stay in Redis and are built from word and bigram features with a small synonym list. Search uses cosine distance and TTL-bound entries. Cache writes require a primary completion with a normal stop. Change the index version when changing normalization or tokenization.

## Inputs and remaining assumptions

The test upstream responses and SSE events are synthetic fixtures based on provider protocol documentation. Live provider responses and invoices were unavailable during the local run. LiteLLM 1.80.17 adapts non-stream OpenAI responses. The Anthropic adapter uses HTTPX directly so completion requests do not depend on LiteLLM’s external tokenizer download. The installed source’s `CustomStreamWrapper` can synthesize a finish chunk on EOF, so streaming uses provider-native SSE over HTTPX to check the protocol’s actual terminal marker.

- [OpenAI chat API](https://platform.openai.com/docs/api-reference/chat/create) and [pricing](https://openai.com/api/pricing/)
- [Anthropic streaming events](https://platform.claude.com/docs/en/build-with-claude/streaming) and [pricing](https://platform.claude.com/docs/en/about-claude/pricing)
- [Pinned LiteLLM distribution and source](https://pypi.org/project/litellm/1.80.17/)
