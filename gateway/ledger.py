import hashlib
from pathlib import Path

import asyncpg


class Ledger:
    def __init__(self, pool: asyncpg.Pool):
        self.pool = pool

    async def initialize(self):
        async with self.pool.acquire() as conn, conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock(782145613)")
            await conn.execute(Path(__file__).with_name("schema.sql").read_text())

    async def authenticate(self, token: str):
        digest = hashlib.sha256(token.encode()).digest()
        return await self.pool.fetchrow(
            """SELECT t.id, t.rpm FROM api_keys k JOIN tenants t ON k.tenant = t.id
               WHERE k.digest = $1 AND NOT k.revoked""", digest,
        )

    async def reserve(self, request_id, tenant, amount):
        async with self.pool.acquire() as conn, conn.transaction():
            allowed = await conn.fetchval(
                """UPDATE tenants SET reserved = reserved + $2
                   WHERE id = $1 AND reserved + spent + $2 <= budget RETURNING true""",
                tenant, amount,
            )
            if allowed:
                await conn.execute(
                    "INSERT INTO requests (id, tenant, reserved) VALUES ($1, $2, $3)",
                    request_id, tenant, amount,
                )
            return bool(allowed)

    async def dispatch(self, request_id, provider, ceiling):
        async with self.pool.acquire() as conn, conn.transaction():
            pending = await conn.fetchval(
                "SELECT settled_at IS NULL FROM requests WHERE id = $1 FOR UPDATE", request_id,
            )
            if not pending:
                raise RuntimeError("Reservation is closed")
            await conn.execute(
                "INSERT INTO attempts (request_id, provider, ceiling) VALUES ($1, $2, $3)",
                request_id, provider, ceiling,
            )

    async def record_usage(self, request_id, provider, charged):
        async with self.pool.acquire() as conn, conn.transaction():
            pending = await conn.fetchval(
                "SELECT settled_at IS NULL FROM requests WHERE id = $1 FOR UPDATE", request_id,
            )
            if pending:
                await conn.execute(
                    """UPDATE attempts SET charged = $3
                       WHERE request_id = $1 AND provider = $2 AND charged IS NULL""",
                    request_id, provider, charged,
                )

    async def settle(self, request_id):
        async with self.pool.acquire() as conn, conn.transaction():
            request = await conn.fetchrow(
                "SELECT * FROM requests WHERE id = $1 FOR UPDATE", request_id,
            )
            if request is None or request["settled_at"] is not None:
                return
            charged = await conn.fetchval(
                """SELECT COALESCE(SUM(COALESCE(charged, ceiling)), 0)::bigint
                   FROM attempts WHERE request_id = $1""", request_id,
            )
            await conn.execute(
                "UPDATE tenants SET reserved = reserved - $2, spent = spent + $3 WHERE id = $1",
                request["tenant"], request["reserved"], charged,
            )
            await conn.execute(
                "UPDATE requests SET charged = $2, settled_at = clock_timestamp() WHERE id = $1",
                request_id, charged,
            )

    async def recover(self):
        # The configured request deadline is at most two minutes.
        stale = await self.pool.fetch(
            """SELECT id FROM requests WHERE settled_at IS NULL
               AND created_at < clock_timestamp() - interval '5 minutes'
               ORDER BY created_at LIMIT 1000""",
        )
        for request in stale:
            await self.settle(request["id"])
        return len(stale)
