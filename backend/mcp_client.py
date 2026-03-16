from __future__ import annotations

import asyncio
import json
import os
from functools import lru_cache
from typing import Any, Dict

from fastmcp import Client
from fastapi import HTTPException

from env_utils import load_root_env
from mcp_server import create_mcp_server


load_root_env()


def _client_mode() -> str:
    return (os.getenv("CDC_ASSISTANT_MCP_MODE", "in_memory").strip() or "in_memory").lower()


@lru_cache(maxsize=1)
def _get_in_memory_server():
    return create_mcp_server()


def _build_client() -> Client:
    mode = _client_mode()

    if mode == "http":
        target_url = os.getenv("CDC_ASSISTANT_MCP_URL", "").strip()
        if not target_url:
            raise HTTPException(
                status_code=503,
                detail="CDC_ASSISTANT_MCP_URL wajib diisi jika CDC_ASSISTANT_MCP_MODE=http.",
            )
        return Client(target_url)

    return Client(_get_in_memory_server())


def _normalize_tool_result_payload(result: Any) -> Dict[str, Any]:
    if hasattr(result, "data"):
        data = getattr(result, "data")
        if isinstance(data, dict):
            return data
        return {"data": data}

    if isinstance(result, dict):
        return result

    if isinstance(result, list):
        return {"items": result}

    try:
        return json.loads(str(result))
    except Exception:
        return {"data": str(result)}


async def _call_tool_async(
    tool_name: str,
    arguments: Dict[str, Any],
    connect_url: str | None = None,
) -> Dict[str, Any]:
    client = _build_client()
    payload = dict(arguments)
    if connect_url and connect_url.strip():
        payload["connect_url"] = connect_url.strip()
    async with client:
        result = await client.call_tool(tool_name, payload)
    return _normalize_tool_result_payload(result)


def call_mcp_tool(
    tool_name: str,
    arguments: Dict[str, Any],
    connect_url: str | None = None,
) -> Dict[str, Any]:
    return asyncio.run(_call_tool_async(tool_name, arguments, connect_url=connect_url))
