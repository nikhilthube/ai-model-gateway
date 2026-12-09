import hashlib
import json
import math
import re
import struct

from redis.exceptions import ResponseError

from .metrics import CACHE

DIMENSIONS = 512
INDEX = "gateway:semantic:v1"
PREFIX = INDEX + ":"
WORDS = re.compile(r"[a-z]+|[0-9]+(?:\.[0-9]+)?")
# The demo maps common paraphrases locally. Keep versioned with the index.
CONCEPTS = {
    "describe": "explain", "clarify": "explain", "overview": "explain",
    "quick": "brief", "short": "brief", "concise": "brief",
    "summary": "summarize", "recap": "summarize", "overviewing": "summarize",
    "meaning": "define", "definition": "define",
    "advantages": "benefits", "downsides": "drawbacks", "disadvantages": "drawbacks",
}
FILLER = {"please", "kindly", "a", "an", "the", "could", "would", "you", "me"}
SAFE_TOPICS = {"http", "https", "dns", "tcp", "udp", "redis", "postgresql", "sql", "json", "xml", "docker", "linux"}
STOP = {"not", "never", "without", "no", "except", "only", "before", "after", "versus", "vs", "or", "and"}
SCOPE_WORDS = {"explain", "summarize", "define", "benefits", "drawbacks", "brief"}


def features(text):
    if not text.isascii() or not re.fullmatch(r"[a-zA-Z\s?.!,]+", text):
        return None
    words = [CONCEPTS.get(word, word) for word in WORDS.findall(text.lower()) if word not in FILLER]
    if not words or any(word in STOP or word[0].isdigit() for word in words):
        return None
    topics = [word for word in words if word in SAFE_TOPICS]
    intents = [word for word in words if word in SCOPE_WORDS - {"brief"}]
    if len(topics) != 1 or len(intents) != 1:
        return None
    guard = (topics[0], intents[0], "brief" in words)
    # Include adjacent terms to retain some word-order information.
    terms = words + [f"{left} {right}" for left, right in zip(words, words[1:])]
    counts = [0.0] * DIMENSIONS
    for term in terms:
        slot = int.from_bytes(hashlib.blake2b(term.encode(), digest_size=4).digest(), "little")
        counts[slot % DIMENSIONS] += 1
    scale = math.sqrt(sum(count * count for count in counts))
    return guard, struct.pack(f"<{DIMENSIONS}f", *(count / scale for count in counts))


class SemanticCache:
    def __init__(self, redis, settings):
        self.redis = redis
        self.settings = settings

    async def initialize(self):
        try:
            await self.redis.execute_command(
                "FT.CREATE", INDEX, "ON", "HASH", "PREFIX", 1, PREFIX, "SCHEMA",
                "scope", "TAG", "embedding", "VECTOR", "FLAT", 6,
                "TYPE", "FLOAT32", "DIM", DIMENSIONS, "DISTANCE_METRIC", "COSINE",
            )
        except ResponseError as exc:
            if "Index already exists" not in str(exc):
                raise

    def prepare(self, tenant, request):
        if request.stream or request.temperature != 0 or len(request.messages) != 1:
            return None
        message = request.messages[0]
        result = features(message.content) if message.role == "user" else None
        if result is None:
            return None
        guard, vector = result
        scope = json.dumps([tenant, request.model, request.max_tokens,
                            [p.model for p in self.settings.providers],
                            self.settings.cache_threshold, guard])
        return hashlib.sha256(scope.encode()).hexdigest(), vector

    async def get(self, prepared):
        scope, vector = prepared
        # VECTOR_RANGE filters by the configured distance inside the tenant/settings scope.
        result = await self.redis.execute_command(
            "FT.SEARCH", INDEX,
            "(@scope:{$scope} @embedding:[VECTOR_RANGE $distance $vector]=>{$yield_distance_as: score})",
            "RETURN", 2, "payload", "score", "SORTBY", "score", "ASC",
            "LIMIT", 0, 1,
            "PARAMS", 6, "scope", scope, "distance", str(1 - self.settings.cache_threshold + 1e-7),
            "vector", vector, "DIALECT", 2,
        )
        if len(result) < 3:
            CACHE.labels("miss").inc()
            return None
        fields = dict(zip(result[2][::2], result[2][1::2]))
        if b"payload" not in fields:
            CACHE.labels("miss").inc()
            return None
        try:
            payload = json.loads(fields[b"payload"])
            message = payload["choices"][0]["message"]
            if not isinstance(message["content"], str):
                raise ValueError("Cached completion must contain text")
        except (ValueError, TypeError, KeyError, IndexError):
            # A stale or damaged entry should not make a healthy provider
            # unavailable. Successful primary responses replace the entry.
            CACHE.labels("error").inc()
            return None
        CACHE.labels("hit").inc()
        return payload

    async def put(self, prepared, payload):
        scope, vector = prepared
        key = PREFIX + scope + ":" + hashlib.sha256(vector).hexdigest()
        async with self.redis.pipeline(transaction=True) as pipe:
            pipe.hset(key, mapping={"scope": scope, "embedding": vector, "payload": json.dumps(payload)})
            pipe.expire(key, self.settings.cache_ttl)
            await pipe.execute()
