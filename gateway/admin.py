import argparse
import asyncio
import hashlib
import os
import secrets
import uuid

import asyncpg

from .ledger import Ledger


async def run(args):
    async with asyncpg.create_pool(os.environ["DATABASE_URL"], min_size=1, max_size=2) as pool:
        ledger = Ledger(pool)
        await ledger.initialize()
        if args.action == "tenant":
            await pool.execute(
                """INSERT INTO tenants (id, budget, rpm) VALUES ($1, $2, $3)
                   ON CONFLICT (id) DO UPDATE SET budget = EXCLUDED.budget, rpm = EXCLUDED.rpm""",
                args.tenant, args.budget, args.rpm,
            )
        elif args.action == "issue":
            token = "gw_" + secrets.token_urlsafe(32)
            key_id = uuid.uuid4()
            await pool.execute(
                "INSERT INTO api_keys (id, tenant, digest) VALUES ($1, $2, $3)",
                key_id, args.tenant, hashlib.sha256(token.encode()).digest(),
            )
            print(f"Key ID {key_id}\n{token}")
        elif args.action == "revoke":
            print(await pool.execute("UPDATE api_keys SET revoked = true WHERE id = $1", args.key_id))
        elif args.action == "recover":
            print(f"Recovered {await ledger.recover()} stale reservations")


def main():
    parser = argparse.ArgumentParser(description="Manage gateway tenants and API keys")
    commands = parser.add_subparsers(dest="action", required=True)
    tenant = commands.add_parser("tenant")
    tenant.add_argument("tenant")
    tenant.add_argument("--budget", type=int, required=True, help="Lifetime budget in nanodollars")
    tenant.add_argument("--rpm", type=int, required=True)
    commands.add_parser("issue").add_argument("tenant")
    commands.add_parser("revoke").add_argument("key_id", type=uuid.UUID)
    commands.add_parser("recover")
    asyncio.run(run(parser.parse_args()))


if __name__ == "__main__":
    main()
