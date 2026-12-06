import asyncio
import os

import httpx

from gateway.config import Provider
from gateway.providers import Providers
from gateway.request import Completion


async def main():
    request = Completion(model="gateway-chat", messages=[{"role": "user", "content": "Reply with OK."}],
                         max_tokens=32)
    models = (("openai", "openai/gpt-4.1-mini", "OPENAI_API_KEY"),
              ("anthropic", "anthropic/claude-haiku-4-5", "ANTHROPIC_API_KEY"))
    async with httpx.AsyncClient(timeout=15) as http:
        adapters = Providers(http)
        for name, model, variable in models:
            if not (key := os.getenv(variable)):
                raise SystemExit(f"Set {variable} to run the live paid smoke test")
            provider = Provider(name, model, key, None, 1, 1)
            reply = await adapters.complete(provider, request, 15)
            assert reply["choices"][0]["message"]["content"]
            async with asyncio.timeout(15):
                chunks = [chunk async for chunk in adapters.stream(provider, request)]
            assert any(choice.get("delta", {}).get("content")
                       for chunk in chunks for choice in chunk.get("choices", []))
            print(f"{name}: text response and complete SSE stream verified")


if __name__ == "__main__":
    asyncio.run(main())
