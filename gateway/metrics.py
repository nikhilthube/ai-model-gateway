from prometheus_client import Counter, Histogram

REQUESTS = Counter("gateway_requests_total", "Requests by result", ["result"])
DURATION = Histogram("gateway_request_seconds", "Request wall time", ["stream"])
FIRST_CONTENT = Histogram("gateway_first_content_seconds", "Time to first streamed content")
ATTEMPTS = Counter("gateway_provider_attempts_total", "Provider attempts by result", ["provider", "result"])
FAILOVER = Counter("gateway_failovers_total", "Fallback attempts")
INTERRUPTIONS = Counter("gateway_stream_interruptions_total", "Interrupted streams")
CACHE = Counter("gateway_cache_total", "Cache lookups by result", ["result"])
BUDGET = Counter("gateway_budget_rejections_total", "Requests rejected by the spend limit")
