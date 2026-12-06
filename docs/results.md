# Verification results

## Integration

**15 integration tests passed** using Python 3.12. The integration suite starts real HTTP servers for the gateway and the synthetic provider fixtures and uses real PostgreSQL 16 and Redis 8 services. Tests exercise final response semantics and persisted budget state.

## Semantic cache

Redis vector search evaluated 20 manually labeled prompt pairs at a 0.92 threshold. Hits were observed for 5 of 9 equivalent pairs (55.6%) and 0 of 11 hard negatives. The total hit rate was 25%. Near negatives cover protocol names, opposing operations, negation, additional topics, numbers, and changes in prompt intent. This small synthetic set measures the behavior of the demo vocabulary and guard rules. Broader prompts and production traffic remain unevaluated.

## Load test

k6 1.3.0 sent 15 requests/s for 15 seconds per profile from the same Cloud machine as the two Uvicorn processes. PostgreSQL and Redis ran in local containers. The machine had a two-vCPU cgroup quota and 8 GiB of memory. Caching was disabled for the test. About half of the requests streamed. The degraded fixture returned HTTP 503 from OpenAI and served normal responses from Anthropic.

| Profile | Requests | Throughput | HTTP errors | Latency p95 | Latency p99 | First content p95 | First content p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Healthy | 225 | 15.0/s | 0% | 40.98 ms | 110.33 ms | 27.31 ms | 38.60 ms |
| Degraded | 225 | 15.0/s | 0% | 49.11 ms | 81.43 ms | 31.90 ms | 40.95 ms |

Both profiles passed all response checks with zero dropped iterations. End-to-end latency comes from k6. The streaming first-content values come from the gateway's `Server-Timing` header, measured immediately before releasing the first content frame. k6 also reports time to first byte. These are single-run results against local fixtures at a fixed arrival rate.

## Live provider checks

The OpenAI and Anthropic smoke tests require live credentials and were skipped. Fixture tests validate the implemented contract for each provider. Invoice reconciliation remains unverified.
