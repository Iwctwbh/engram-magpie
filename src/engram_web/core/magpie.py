"""Local Magpie gateway, independent of the user's direct AI credentials."""

import json
import os
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, build_opener


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def gateway():
    addr = os.getenv("MAGPIE_ADDR") or "127.0.0.1:3425"
    parsed = urlsplit(addr if "://" in addr else "http://" + addr)
    if parsed.hostname not in ("127.0.0.1", "localhost", "::1") or not parsed.port:
        raise ValueError("仅支持本机 Magpie 网关")
    return f"http://127.0.0.1:{parsed.port}/v1"


def models(kind="chat"):
    try:
        opener = build_opener(ProxyHandler({}), NoRedirect)
        with opener.open(gateway() + "/models", timeout=4) as response:
            rows = json.loads(response.read(2_000_000))["data"]
        rows = [row for row in rows if isinstance(row, dict)]
        if kind == "embedding":
            return sorted({row["id"] for row in rows
                if isinstance(row.get("id"), str)
                and 0 < len(row["id"]) <= 240
                and (row.get("kind") == "embedding"
                     or any(c in row["id"].lower() for c in ("embedding", "embed")))})
        return sorted({
                row["id"]
                for row in rows
                if isinstance(row.get("id"), str)
                and 0 < len(row["id"]) <= 240
                and row.get("kind") in (None, "", "chat", "text", "llm")
                and not any(c in row["id"].lower() for c in ("embedding", "rerank"))
            })
    except (OSError, KeyError, ValueError, TypeError) as exc:
        raise ValueError("无法读取本机 Magpie 模型，请检查网关地址和访问权限") from exc


def embedding_models():
    return models("embedding")


def connection(model):
    return {
        "model": model,
        "base_url": gateway(),
        "proxy_mode": "direct",
        "timeout": 60,
        "magpie_internal": True,
    }
