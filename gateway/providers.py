import json
from dataclasses import dataclass

import httpx
import litellm
from anyio import CancelScope
from openai import OpenAIError

litellm.telemetry = False
litellm.suppress_debug_info = True
litellm.turn_off_message_logging = True


@dataclass
class UpstreamError(Exception):
    status: int
    retryable: bool
    unbilled: bool = False
    retry_after: str | None = None


def status_error(status, headers=None):
    retry_after = (headers or {}).get("retry-after")
    if not retry_after or not retry_after.isascii() or not retry_after.isdigit() or len(retry_after) > 8:
        retry_after = None
    return UpstreamError(status, status in {408, 429} or status >= 500,
                         status in {400, 401, 403, 404, 422, 429}, retry_after)


class Providers:
    def __init__(self, http: httpx.AsyncClient):
        self.http = http

    async def complete(self, provider, request, timeout):
        if provider.model.startswith("anthropic/"):
            url, headers, body = anthropic_request(provider, request)
            try:
                response = await self.http.post(url, headers=headers, json=body)
                if response.status_code != 200:
                    raise status_error(response.status_code, response.headers)
                data = response.json()
                content = "".join(block["text"] for block in data["content"] if block["type"] == "text")
                usage = data.get("usage") or {}
                return {
                    "object": "chat.completion",
                    "choices": [{"index": 0, "message": {"role": "assistant", "content": content},
                                 "finish_reason": "length" if data["stop_reason"] == "max_tokens" else "stop"}],
                    "usage": token_usage(usage.get("input_tokens"), usage.get("output_tokens")),
                }
            except httpx.ConnectError as exc:
                raise UpstreamError(502, True, unbilled=True) from exc
            except (httpx.HTTPError, ValueError, KeyError, TypeError) as exc:
                raise UpstreamError(502, True) from exc

        try:
            response = await litellm.acompletion(
                model=provider.model,
                api_key=provider.key,
                api_base=provider.base,
                messages=[message.model_dump() for message in request.messages],
                temperature=request.temperature,
                max_tokens=request.max_tokens,
                timeout=timeout,
                num_retries=0,
                max_retries=0,
            )
            data = response.model_dump(exclude_none=True, warnings=False)
            if not isinstance(data["choices"][0]["message"].get("content"), str):
                raise UpstreamError(502, True)
            return data
        except (litellm.Timeout, TimeoutError) as exc:
            raise UpstreamError(504, True) from exc
        except litellm.APIConnectionError as exc:
            raise UpstreamError(502, True) from exc
        except OpenAIError as exc:
            raise status_error(getattr(exc, "status_code", 502) or 502,
                               getattr(getattr(exc, "response", None), "headers", None)) from exc
        except (AttributeError, IndexError, KeyError, TypeError, ValueError) as exc:
            raise UpstreamError(502, True) from exc

    async def stream(self, provider, request):
        vendor, model = provider.model.split("/", 1)
        if vendor == "anthropic":
            url, headers, body = anthropic_request(provider, request)
            normalize = AnthropicEvents()
        else:
            base = provider.base or "https://api.openai.com/v1"
            url = base.rstrip("/") + "/chat/completions"
            headers = {"Authorization": f"Bearer {provider.key}"}
            body = request.model_dump()
            body.update(model=model, stream_options={"include_usage": True})
            normalize = OpenAIEvents()
        try:
            message = self.http.build_request("POST", url, json=body, headers=headers)
            response = await self.http.send(message, stream=True)
            try:
                if response.status_code != 200:
                    raise status_error(response.status_code, response.headers)
                async for raw in sse_data(response):
                    chunk, terminal = normalize.parse(raw)
                    if chunk:
                        yield chunk
                    if terminal:
                        return
            finally:
                with CancelScope(shield=True):
                    await response.aclose()
            raise UpstreamError(502, True)
        except httpx.TimeoutException as exc:
            raise UpstreamError(504, True) from exc
        except httpx.ConnectError as exc:
            raise UpstreamError(502, True, unbilled=True) from exc
        except (httpx.HTTPError, ValueError, KeyError, TypeError, AttributeError, IndexError) as exc:
            raise UpstreamError(502, True) from exc


def anthropic_request(provider, request):
    base = (provider.base or "https://api.anthropic.com").rstrip("/")
    url = base if base.endswith("/v1/messages") else base + "/v1/messages"
    headers = {"x-api-key": provider.key, "anthropic-version": "2023-06-01"}
    body = request.model_dump()
    body["model"] = provider.model.split("/", 1)[1]
    body["messages"] = [message.model_dump() for message in request.messages if message.role != "system"]
    system = [message.content for message in request.messages if message.role == "system"]
    if system:
        body["system"] = "\n\n".join(system)
    return url, headers, body


def token_usage(prompt, completion):
    if type(prompt) is int and type(completion) is int:
        return {"prompt_tokens": prompt, "completion_tokens": completion, "total_tokens": prompt + completion}
    return None


async def sse_data(response):
    lines = []
    async for line in response.aiter_lines():
        if line.startswith("data:"):
            lines.append(line[5:].lstrip(" "))
        elif not line and lines:
            yield "\n".join(lines)
            lines.clear()


class OpenAIEvents:
    def __init__(self):
        self.finished = False

    def parse(self, raw):
        if raw == "[DONE]":
            if not self.finished:
                raise UpstreamError(502, True)
            return None, True
        data = json.loads(raw)
        if "error" in data:
            raise UpstreamError(502, True)
        choices = data["choices"]
        if choices and choices[0].get("finish_reason"):
            self.finished = True
        return data, False


class AnthropicEvents:
    def __init__(self):
        self.input_tokens = None
        self.finished = False

    def parse(self, raw):
        data = json.loads(raw)
        kind = data["type"]
        if kind == "error":
            raise UpstreamError(502, True)
        if kind == "message_start":
            self.input_tokens = data["message"].get("usage", {}).get("input_tokens")
        if kind == "content_block_delta" and data["delta"]["type"] == "text_delta":
            return {"choices": [{"index": 0, "delta": {"content": data["delta"]["text"]},
                                 "finish_reason": None}]}, False
        if kind == "message_delta" and data["delta"].get("stop_reason"):
            self.finished = True
            stop = data["delta"]["stop_reason"]
            chunk = {"choices": [{"index": 0, "delta": {},
                                  "finish_reason": "length" if stop == "max_tokens" else "stop"}]}
            if usage := token_usage(self.input_tokens, data.get("usage", {}).get("output_tokens")):
                chunk["usage"] = usage
            return chunk, False
        if kind == "message_stop":
            if not self.finished:
                raise UpstreamError(502, True)
            return None, True
        return None, False
