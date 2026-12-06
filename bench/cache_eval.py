import asyncio
import json
import os
import uuid

from redis.asyncio import Redis

from gateway.cache import SemanticCache
from gateway.config import Settings
from gateway.request import Completion

PAIRS = (
    ("Explain DNS briefly", "Describe DNS briefly", True),
    ("Please define HTTP", "Kindly define HTTP", True),
    ("Summarize TCP", "Recap TCP", True),
    ("Describe Docker briefly", "Explain Docker briefly", True),
    ("Explain PostgreSQL", "Overview PostgreSQL", True),
    ("Define Redis", "Please tell me the meaning of Redis", True),
    ("Explain HTTPS", "Walk me through how HTTPS works", True),
    ("Explain SQL briefly", "Explain SQL in a few sentences", True),
    ("Explain HTTP", "Explain HTTPS", False),
    ("Explain how Redis starts", "Explain how Redis stops", False),
    ("Describe Docker briefly", "Describe Docker in detail", False),
    ("Explain benefits of Docker", "Explain drawbacks of Docker", False),
    ("Explain DNS briefly", "Explain DNS but not briefly", False),
    ("Explain JSON", "Explain JSON and XML", False),
    ("Explain TCP SYN", "Explain TCP ACK", False),
    ("Explain DNS port lookup", "Explain DNS port 53 lookup", False),
    ("Explain Linux user permissions", "Explain Linux root permissions", False),
    ("Explain SQL insert", "Explain insert SQL", True),
    ("Explain PostgreSQL lock ordering", "Explain PostgreSQL ordering lock", False),
    ("Explain Redis with persistence", "Explain Redis without persistence", False),
)


def request(prompt):
    return Completion(model="gateway-chat", messages=[{"role": "user", "content": prompt}])


async def main():
    settings = Settings.load()
    async with Redis.from_url(os.environ["REDIS_URL"], protocol=2) as redis:
        cache = SemanticCache(redis, settings)
        await cache.initialize()
        paired_hits = {True: 0, False: 0}
        totals = {True: 0, False: 0}
        for source, query, equivalent in PAIRS:
            tenant = uuid.uuid4().hex
            original = cache.prepare(tenant, request(source))
            candidate = cache.prepare(tenant, request(query))
            if original is not None:
                await cache.put(original, {"origin": source})
            hit = candidate is not None and await cache.get(candidate) is not None
            totals[equivalent] += 1
            paired_hits[equivalent] += hit
            print(f"{'hit' if hit else 'miss':4} | {'equivalent' if equivalent else 'different':10} | {query}")
        print(json.dumps({
            "threshold": settings.cache_threshold,
            "hit_rate": sum(paired_hits.values()) / len(PAIRS),
            "equivalent_hits": paired_hits[True],
            "equivalent_pairs": totals[True],
            "false_hits": paired_hits[False],
            "hard_negative_pairs": totals[False],
            "false_hit_rate": paired_hits[False] / totals[False],
        }))


if __name__ == "__main__":
    asyncio.run(main())
