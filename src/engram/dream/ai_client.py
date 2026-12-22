"""AI transport layer: config resolution, chat call, bounded retry with
budgeted backoff. No engine state is touched here."""
from __future__ import annotations

import json
import random
import uuid
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener

from ..connections import connection_proxy, resolve_connection, valid_url
from ..paths import config_path

MAX_ATTEMPTS = 3                 # initial request + two extra attempts
MAX_RETRY_WAIT_SECONDS = 60.0
MAX_TOTAL_RETRY_WAIT_SECONDS = 120.0

class AIError(Exception):
    """Structured model/transport failure retained in the audit log."""

    def __init__(self, message: str, *, category: str = "unknown",
                 retryable: bool = False, status_code: int | None = None,
                 retry_after: float | None = None):
        super().__init__(message)
        self.category = category
        self.retryable = bool(retryable)
        self.status_code = status_code
        self.retry_after = retry_after


class AITransportError(AIError):
    """HTTP/network error with retry metadata preserved."""


class AIProtocolError(AIError):
    """The endpoint returned a response outside the JSON contract."""


class StopRequested(Exception):
    """Internal soft stop used to end a pending retry/wait immediately."""


def _retry_after(value: str | None, *, now=None) -> float | None:
    """Parse a legal Retry-After value; malformed values are ignored."""
    if not value:
        return None
    raw = str(value).strip()
    try:
        seconds = float(raw)
        return max(0.0, seconds) if seconds >= 0 else None
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        current = now or datetime.now(UTC)
        return max(0.0, (dt - current).total_seconds())
    except (TypeError, ValueError, OverflowError):
        return None


def _config_generation(config: dict) -> dict:
    explicit = config.get("generation")
    if isinstance(explicit, dict):
        return dict(explicit)
    out = {}
    for key in ("temperature", "top_p", "max_tokens", "seed", "response_format"):
        if key in config:
            out[key] = config[key]
    out.setdefault("stream", False)
    out.setdefault("response_format", {"type": "json_object"})
    return out


def from_file(path=None):
    target = config_path(path)
    if path is None and not target.exists():
        return configured({})
    from ..connections import config
    return configured(config(target))


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def configured(data):
    if data.get("ai_connection") == "magpie":
        from engram_web.core import magpie
        model = data.get("ai_selected_model", "")
        connection = magpie.connection(model)
        connection_id = "magpie"
        model_version = data.get("ai_model_version") or model
    elif data.get("ai_connection"):
        connection = resolve_connection(data, data["ai_connection"])
        model = data.get("ai_selected_model", "")
        connection_id = data.get("ai_connection")
        model_version = data.get("ai_model_version") or model
    else:
        connection = data.get("ai") or {}
        model = connection.get("model", "")
        connection_id = connection.get("connection_id") or connection.get("id")
        model_version = connection.get("model_version") or model
    if not model or not valid_url(connection.get("base_url", "")):
        raise ValueError("请在设置中选择 AI 连接和模型，再运行 AI 裁决")
    return {
        "base_url": connection["base_url"].rstrip("/"),
        "api_key": connection.get("api_key", ""),
        "proxy_mode": connection.get("proxy_mode", "auto"),
        "model": model,
        "model_version": model_version,
        "connection_id": connection_id or "",
        **({"magpie_internal": True} if connection_id == "magpie" else {}),
        "generation": _config_generation({**data, **connection}),
    }


def chat(config, messages):
    """Call an OpenAI-compatible endpoint and retain structured failures."""
    if config.get("magpie_internal"):
        messages = [
            {**m, "content": "[engram-internal]\n" + m["content"]}
            if m["role"] == "user" else m for m in messages
        ]
    body = json.dumps({
        "model": config["model"], "messages": messages,
        "stream": False, "response_format": {"type": "json_object"},
    }, ensure_ascii=False).encode()
    headers = {"Content-Type": "application/json"}
    if config.get("api_key"):
        headers["Authorization"] = "Bearer " + config["api_key"]
    url = config["base_url"]
    if not url.endswith("/chat/completions"):
        url += "/chat/completions"
    try:
        with build_opener(_NoRedirect, connection_proxy(config)).open(
                Request(url, data=body, headers=headers),
                timeout=float(config.get("timeout", 120))) as response:
            raw = response.read(2_000_001)
        if len(raw) > 2_000_000:
            raise AIProtocolError("AI 响应超过大小限制", category="response-too-large")
        data = json.loads(raw)
        if not isinstance(data, dict):
            raise AIProtocolError("AI 返回格式无效", category="invalid-response")
        finish = (data.get("choices") or [{}])[0].get("finish_reason")
        if finish not in (None, "stop"):
            raise AIProtocolError("AI 响应未完整结束，未发布裁决",
                                  category="incomplete-response")
        content = data["choices"][0]["message"]["content"]
        result = json.loads(content)
        if not isinstance(result, dict):
            raise AIProtocolError("AI 必须返回 JSON 对象",
                                  category="invalid-response")
        usage = data.get("usage") or {}
        usage = {k: v for k, v in usage.items()
                 if k in ("prompt_tokens", "completion_tokens", "total_tokens")
                 and isinstance(v, int) and v >= 0}
        return result, usage
    except HTTPError as exc:
        retryable = exc.code == 429 or 500 <= exc.code < 600 or exc.code == 408
        category = ("rate-limit" if exc.code == 429 else
                    "server" if 500 <= exc.code < 600 else
                    "auth" if exc.code in (401, 403) else "http")
        raise AITransportError(
            f"AI 服务 HTTP {exc.code}", category=category,
            retryable=retryable, status_code=exc.code,
            retry_after=_retry_after(exc.headers.get("Retry-After")
                                     if exc.headers else None)) from None
    except (URLError, TimeoutError) as exc:
        raise AITransportError("AI 服务连接失败或超时", category="network",
                               retryable=True) from exc
    except AIError:
        raise
    except (KeyError, IndexError, TypeError, json.JSONDecodeError) as exc:
        raise AIProtocolError(
            "AI 返回格式无效；需要兼容 chat/completions 的 JSON 响应",
            category="invalid-response") from exc


def _classify_error(exc: BaseException) -> AIError:
    if isinstance(exc, AIError):
        return exc
    # Caller-provided fakes and adapters historically raise ValueError.  They
    # are isolated as deterministic contract failures and do not trigger
    # retries unless they opt into AIError metadata.
    return AIProtocolError(str(exc) or type(exc).__name__,
                          category="caller-error", retryable=False)


def _usage_value(usage: dict | None, key: str) -> int | None:
    value = (usage or {}).get(key)
    return value if isinstance(value, int) and value >= 0 else None


def _sleep_cancelled(delay: float, stop_requested, *, sleep_fn=sleep,
                     clock=monotonic) -> bool:
    """Sleep in short slices so a soft stop ends a long Retry-After."""
    if delay <= 0:
        return True
    deadline = clock() + delay
    virtual_elapsed = 0.0
    while True:
        if stop_requested is not None and stop_requested():
            return False
        left = deadline - clock() - virtual_elapsed
        if left <= 0:
            return True
        slice_seconds = min(left, 0.25)
        before = clock()
        sleep_fn(slice_seconds)
        after = clock()
        # A no-op fake sleeper should not turn a bounded test into a real
        # minute-long wait. Count the requested slice in virtual time when
        # the injected clock did not advance itself.
        if after <= before:
            virtual_elapsed += slice_seconds


def bounded_retry(call, *, stop_requested=None, max_attempts: int = MAX_ATTEMPTS,
                  max_wait: float = MAX_RETRY_WAIT_SECONDS,
                  max_total_wait: float = MAX_TOTAL_RETRY_WAIT_SECONDS,
                  sleep_fn=None, clock=None, jitter=None,
                  on_wait=None):
    """Run a structured call with bounded, cancellable retries.

    Returns ``(result, usage, attempts, retry_wait_seconds)``.  Every caller
    attempt is represented in ``attempts``; unknown usage is kept as null.
    """
    attempts = []
    waited = 0.0
    sleep_fn = sleep_fn or sleep
    clock = clock or monotonic
    jitter = jitter or (lambda _index: random.uniform(0.0, 0.25))
    for number in range(1, max(1, int(max_attempts)) + 1):
        if stop_requested is not None and stop_requested():
            raise StopRequested()
        attempt_id = "att-" + uuid.uuid4().hex[:16]
        started = clock()
        try:
            result, usage = call(number, attempt_id)
            attempts.append({
                "attempt_id": attempt_id, "attempt": number,
                "retry": number - 1, "ok": True, "category": "success",
                "seconds": round(max(0.0, clock() - started), 3),
                "usage": {
                    "prompt_tokens": _usage_value(usage, "prompt_tokens"),
                    "completion_tokens": _usage_value(usage, "completion_tokens"),
                    "total_tokens": _usage_value(usage, "total_tokens"),
                },
            })
            return result, usage or {}, attempts, waited
        except Exception as raw:  # noqa: BLE001 - classify adapter failures
            exc = _classify_error(raw)
            attempts.append({
                "attempt_id": attempt_id, "attempt": number,
                "retry": number - 1, "ok": False,
                "category": exc.category, "status_code": exc.status_code,
                "retry_after": exc.retry_after,
                "seconds": round(max(0.0, clock() - started), 3),
                "usage": {"prompt_tokens": None, "completion_tokens": None,
                           "total_tokens": None, "unknown": True},
                "error": str(exc),
            })
            if not exc.retryable or number >= max_attempts:
                raise exc
            delay = exc.retry_after
            if delay is None:
                delay = (2 ** (number - 1)) + jitter(number)
            delay = min(max_wait, max(0.0, float(delay)))
            remaining = max_total_wait - waited
            if remaining <= 0:
                raise AITransportError(
                    "AI 重试总等待时间已达上限", category="retry-budget",
                    retryable=False, status_code=exc.status_code)
            delay = min(delay, remaining)
            waited += delay
            if on_wait is not None:
                on_wait(clock() + delay, delay, number)
            if not _sleep_cancelled(delay, stop_requested,
                                    sleep_fn=sleep_fn, clock=clock):
                raise StopRequested()
    raise RuntimeError("unreachable retry state")


