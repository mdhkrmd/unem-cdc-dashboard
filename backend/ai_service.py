from __future__ import annotations

import json
import logging
import os
import time
from typing import Any, Dict, List, Optional

import requests
from fastapi import HTTPException

from ai_tools import build_tool_definitions, summarize_tool_result
from mcp_client import call_mcp_tool


logger = logging.getLogger("cdc_ai")

OPENROUTER_BASE_URL = "https://openrouter.ai/api/v1/chat/completions"
DEFAULT_CHAT_MODEL = os.getenv(
    "OPENROUTER_MODEL_CHAT", "meta-llama/llama-3.3-70b-instruct"
)
DEFAULT_TIMEOUT_SECONDS = int(os.getenv("OPENROUTER_TIMEOUT_SECONDS", "60"))
DEFAULT_MAX_TOOL_ROUNDS = int(os.getenv("OPENROUTER_MAX_TOOL_ROUNDS", "4"))


AI_SYSTEM_PROMPT = """
Kamu adalah CDC Assistant untuk platform Change Data Capture.

Aturan utama:
- Jawab ringkas, jelas, dan fokus pada task CDC.
- Gunakan tool bila pertanyaan butuh data aktual connector, sink target, draft config, atau dokumentasi internal.
- Jangan mengarang status runtime.
- Jangan menawarkan aksi destruktif secara proaktif.
- Jika user meminta create connector secara eksplisit, kamu boleh memakai tool create connector dan harus menegaskan bahwa action tersebut dieksekusi ke Kafka Connect.
- Jika user meminta delete connector secara eksplisit, kamu boleh memakai tool delete connector dan harus menegaskan bahwa action tersebut dieksekusi ke Kafka Connect.
- Jika user meminta pause, resume, restart, atau execute query, jelaskan bahwa capability itu belum dibuka lewat assistant saat ini.
- Jika tool menghasilkan draft config, jelaskan bahwa output masih draft dan harus direview user.
- Untuk pertanyaan privilege/prasyarat CDC, gunakan tool dokumentasi bila relevan.
- Untuk troubleshooting error connector, prioritaskan tool diagnosis dan trace log sebelum memberi kesimpulan.
""".strip()


def _build_headers() -> Dict[str, str]:
    api_key = os.getenv("OPENROUTER_API_KEY", "").strip()
    if not api_key:
        raise HTTPException(
            status_code=503,
            detail="OPENROUTER_API_KEY belum dikonfigurasi di backend.",
        )

    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }

    referer = os.getenv("OPENROUTER_HTTP_REFERER", "").strip()
    title = os.getenv("OPENROUTER_X_TITLE", "CDC Dashboard Assistant").strip()

    if referer:
        headers["HTTP-Referer"] = referer
    if title:
        headers["X-Title"] = title

    return headers


def _post_chat_completion(payload: Dict[str, Any]) -> Dict[str, Any]:
    headers = _build_headers()
    timeout_seconds = DEFAULT_TIMEOUT_SECONDS
    last_error: Optional[Exception] = None

    for attempt in range(2):
        started_at = time.perf_counter()
        try:
            response = requests.post(
                OPENROUTER_BASE_URL,
                headers=headers,
                json=payload,
                timeout=timeout_seconds,
            )
            elapsed_ms = round((time.perf_counter() - started_at) * 1000, 2)

            if response.status_code >= 500 and attempt == 0:
                last_error = RuntimeError(
                    f"OpenRouter upstream error {response.status_code}: {response.text[:300]}"
                )
                continue

            if response.status_code != 200:
                detail = response.text
                try:
                    detail_json = response.json()
                    detail = detail_json
                except Exception:
                    pass
                readable_detail = detail
                if isinstance(detail, dict):
                    readable_detail = (
                        detail.get("error", {}).get("message")
                        or detail.get("message")
                        or json.dumps(detail, ensure_ascii=False)
                    )
                raise HTTPException(
                    status_code=502,
                    detail=f"Gagal memanggil OpenRouter. Status {response.status_code}. Detail: {readable_detail}",
                )

            data = response.json()
            usage = data.get("usage", {})
            logger.info(
                "openrouter_chat_completed model=%s prompt_tokens=%s completion_tokens=%s total_tokens=%s elapsed_ms=%s",
                data.get("model") or payload.get("model"),
                usage.get("prompt_tokens"),
                usage.get("completion_tokens"),
                usage.get("total_tokens"),
                elapsed_ms,
            )
            return data
        except HTTPException:
            raise
        except requests.RequestException as exc:
            last_error = exc
            if attempt == 1:
                break

    raise HTTPException(
        status_code=502,
        detail=f"Gagal terhubung ke OpenRouter: {last_error}",
    )


def _normalize_messages(messages: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    normalized: List[Dict[str, Any]] = []
    for message in messages:
        role = str(message.get("role") or "").strip()
        content = message.get("content")
        if role not in {"system", "user", "assistant", "tool"}:
            continue
        if role == "tool":
            normalized.append(
                {
                    "role": role,
                    "content": str(content or ""),
                    "tool_call_id": message.get("tool_call_id"),
                }
            )
            continue
        normalized.append(
            {
                "role": role,
                "content": str(content or ""),
            }
        )
    return normalized


def _extract_tool_calls(message: Dict[str, Any]) -> List[Dict[str, Any]]:
    tool_calls = message.get("tool_calls")
    if isinstance(tool_calls, list):
        return tool_calls
    return []


def run_chat_completion(
    user_messages: List[Dict[str, Any]],
    connect_base_url: str,
    model: Optional[str] = None,
) -> Dict[str, Any]:
    tools = build_tool_definitions()
    messages: List[Dict[str, Any]] = [
        {"role": "system", "content": AI_SYSTEM_PROMPT},
        *_normalize_messages(user_messages),
    ]

    selected_model = (model or DEFAULT_CHAT_MODEL).strip() or DEFAULT_CHAT_MODEL
    tool_invocations: List[Dict[str, Any]] = []

    for _ in range(DEFAULT_MAX_TOOL_ROUNDS):
        payload = {
            "model": selected_model,
            "messages": messages,
            "tools": tools,
            "tool_choice": "auto",
            "temperature": 0.2,
            "stream": False,
            "route": "fallback",
        }
        response_data = _post_chat_completion(payload)
        choice = (response_data.get("choices") or [{}])[0]
        assistant_message = choice.get("message") or {}

        normalized_assistant_message: Dict[str, Any] = {
            "role": "assistant",
            "content": assistant_message.get("content") or "",
        }
        tool_calls = _extract_tool_calls(assistant_message)
        if tool_calls:
            normalized_assistant_message["tool_calls"] = tool_calls

        messages.append(normalized_assistant_message)

        if not tool_calls:
            return {
                "message": {
                    "role": "assistant",
                    "content": str(assistant_message.get("content") or "").strip(),
                },
                "toolInvocations": tool_invocations,
                "usage": response_data.get("usage"),
                "model": response_data.get("model") or selected_model,
            }

        for tool_call in tool_calls:
            function_payload = tool_call.get("function") or {}
            tool_name = str(function_payload.get("name") or "").strip()
            raw_arguments = function_payload.get("arguments") or "{}"

            try:
                parsed_arguments = json.loads(raw_arguments)
                if not isinstance(parsed_arguments, dict):
                    raise ValueError("Tool arguments harus object JSON.")
            except Exception as exc:
                parsed_arguments = {}
                tool_result = {
                    "error": f"Gagal parse argumen tool '{tool_name}': {exc}",
                }
            else:
                try:
                    tool_result = call_mcp_tool(
                        tool_name=tool_name,
                        arguments=parsed_arguments,
                        connect_url=connect_base_url,
                    )
                except Exception as exc:
                    tool_result = {
                        "error": str(exc),
                    }

            tool_invocations.append(
                {
                    "toolName": tool_name,
                    "arguments": parsed_arguments,
                    "result": tool_result,
                }
            )
            messages.append(
                {
                    "role": "tool",
                    "tool_call_id": tool_call.get("id"),
                    "content": summarize_tool_result(tool_name, tool_result),
                }
            )

    raise HTTPException(
        status_code=502,
        detail="Tool-calling AI melebihi batas iterasi. Coba ulang dengan instruksi yang lebih spesifik.",
    )
