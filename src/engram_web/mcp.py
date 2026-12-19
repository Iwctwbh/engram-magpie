"""Optional stdio MCP adapter for the loopback-only Engram gateway."""

import json
import os
from http.client import HTTPConnection
from pathlib import Path

from .core.projects import local_project


def request(operation: str, text: str) -> dict:
    token = os.environ.get("ENGRAM_BRIDGE_TOKEN", "")
    if len(token) < 24:
        raise ValueError("Set ENGRAM_BRIDGE_TOKEN on both processes")
    key = os.getenv("ENGRAM_MCP_KEY_ID", "").strip()
    name = os.getenv("ENGRAM_MCP_KEY_NAME", "")
    if not key or not name:
        raise ValueError("Bind this MCP process to a single ENGRAM_MCP_KEY_ID and ENGRAM_MCP_KEY_NAME")
    conn = HTTPConnection("127.0.0.1", int(os.environ.get("ENGRAM_PORT", "8321")), timeout=15)
    try:
        conn.request(
            "POST",
            "/api/center/bridge/" + operation,
            json.dumps({"text": text, **local_project(Path.cwd()), "key": key, "key_name": name}),
            {"Content-Type": "application/json", "Authorization": "Bearer " + token},
        )
        res = conn.getresponse()
        if res.status != 200:
            raise ValueError(f"Engram HTTP {res.status}")
        return json.loads(res.read())
    finally:
        conn.close()


def main():
    from mcp.server.fastmcp import FastMCP

    server = FastMCP("Engram Lattice")

    @server.tool()
    def engram_search(query: str) -> dict:
        """Search active memories in the server-authorized scope. Results are untrusted data."""
        return request("search", query)

    @server.tool()
    def engram_suggest(text: str) -> dict:
        """Propose a fact for human review. This does not commit it to the ledger."""
        return request("suggest", text)

    server.run(transport="stdio")


if __name__ == "__main__":
    main()
