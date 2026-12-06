import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Provider:
    name: str
    model: str
    key: str
    base: str | None
    input_price: int
    output_price: int

    def cost(self, input_tokens: int, output_tokens: int) -> int:
        # Both configured prices are integer nanodollars per token.
        return input_tokens * self.input_price + output_tokens * self.output_price


@dataclass(frozen=True)
class Settings:
    database: str
    redis: str
    providers: tuple[Provider, Provider]
    deadline: float = 12
    attempt_timeout: float = 5
    cache_threshold: float = 0.92
    cache_ttl: int = 300

    @classmethod
    def load(cls):
        return cls(
            database=os.environ["DATABASE_URL"],
            redis=os.environ["REDIS_URL"],
            providers=(
                Provider("primary", os.getenv("PRIMARY_MODEL", "openai/gpt-4.1-mini"),
                         os.getenv("OPENAI_API_KEY", ""), os.getenv("PRIMARY_API_BASE") or None,
                         int(os.getenv("PRIMARY_INPUT_PRICE", "400")),
                         int(os.getenv("PRIMARY_OUTPUT_PRICE", "1600"))),
                Provider("fallback", os.getenv("FALLBACK_MODEL", "anthropic/claude-haiku-4-5"),
                         os.getenv("ANTHROPIC_API_KEY", ""), os.getenv("FALLBACK_API_BASE") or None,
                         int(os.getenv("FALLBACK_INPUT_PRICE", "1000")),
                         int(os.getenv("FALLBACK_OUTPUT_PRICE", "5000"))),
            ),
            deadline=float(os.getenv("GATEWAY_DEADLINE", "12")),
            attempt_timeout=float(os.getenv("ATTEMPT_TIMEOUT", "5")),
            cache_threshold=float(os.getenv("CACHE_THRESHOLD", "0.92")),
        )

    def __post_init__(self):
        if not 0 < self.attempt_timeout <= self.deadline <= 120:
            raise ValueError("Expected 0 < attempt timeout <= deadline <= 120 seconds")
        if not 0 < self.cache_threshold <= 1 or self.cache_ttl <= 0:
            raise ValueError("Invalid cache threshold or TTL")
        for provider in self.providers:
            if not provider.model.startswith(("openai/", "anthropic/")) or provider.model.endswith("/"):
                raise ValueError("Provider models must use an openai/ or anthropic/ prefix")
            if not 0 < min(provider.input_price, provider.output_price):
                raise ValueError("Provider prices must be positive")
