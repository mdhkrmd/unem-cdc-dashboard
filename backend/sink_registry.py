from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from threading import Lock
from typing import Any, Dict, List, Optional
from uuid import uuid4


BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
REGISTRY_PATH = DATA_DIR / "sink_targets.json"
_REGISTRY_LOCK = Lock()
LEGACY_SINK_CONNECT_URL = "http://76.13.198.32:18083"
DEFAULT_SINK_CONNECT_URL = os.getenv("KAFKA_SINK_CONNECT_URL", LEGACY_SINK_CONNECT_URL).strip() or LEGACY_SINK_CONNECT_URL
DEFAULT_SINK_BOOTSTRAP_SERVERS = os.getenv("KAFKA_SINK_BOOTSTRAP_SERVERS", "kafka-sink:29093").strip() or "kafka-sink:29093"


def _default_sink_description(connect_url: str) -> str:
    return f"Sink Kafka managed via {connect_url}"


def _is_legacy_demo_sink_target(item: Dict[str, Any]) -> bool:
    name = (item.get("name") or "").strip().lower()
    connect_url = (item.get("connectUrl") or "").strip().rstrip("/")
    return name == "mirror-source-a-to-sink-b" and connect_url == LEGACY_SINK_CONNECT_URL


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _ensure_registry_file() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    if not REGISTRY_PATH.exists():
        REGISTRY_PATH.write_text("[]", encoding="utf-8")


def _normalize_text(value: Optional[str]) -> Optional[str]:
    if value is None:
        return None
    trimmed = value.strip()
    return trimmed or None


def _normalize_output_format(value: Optional[str]) -> str:
    normalized = (value or "normal").strip().lower()
    return normalized if normalized in {"normal", "flat"} else "normal"


def _normalize_sink_target(item: Dict[str, Any]) -> Dict[str, Any]:
    connect_url = _normalize_text(item.get("connectUrl"))
    if connect_url == LEGACY_SINK_CONNECT_URL:
        connect_url = DEFAULT_SINK_CONNECT_URL

    bootstrap_servers = _normalize_text(item.get("bootstrapServers"))
    if not bootstrap_servers:
        bootstrap_servers = DEFAULT_SINK_BOOTSTRAP_SERVERS

    description = _normalize_text(item.get("description"))
    legacy_descriptions = {
        _default_sink_description(LEGACY_SINK_CONNECT_URL),
        "Sink Kafka managed via default runtime endpoint",
    }
    if not description or description in legacy_descriptions:
        description = _default_sink_description(connect_url or DEFAULT_SINK_CONNECT_URL)

    return {
        "id": item.get("id") or uuid4().hex,
        "name": (item.get("name") or "").strip(),
        "deploymentMode": item.get("deploymentMode") or "managed_connect",
        "connectUrl": connect_url,
        "bootstrapServers": bootstrap_servers,
        "description": description,
        "outputFormat": _normalize_output_format(item.get("outputFormat")),
        "isActive": bool(item.get("isActive", True)),
        "createdAt": item.get("createdAt") or _utc_now(),
        "updatedAt": _utc_now(),
    }


def load_sink_targets() -> List[Dict[str, Any]]:
    _ensure_registry_file()
    with _REGISTRY_LOCK:
        raw = REGISTRY_PATH.read_text(encoding="utf-8")
        data = json.loads(raw or "[]")

    if not isinstance(data, list):
        return []

    normalized_items = [
        _normalize_sink_target(item)
        for item in data
        if (
            isinstance(item, dict)
            and (item.get("name") or "").strip()
            and not _is_legacy_demo_sink_target(item)
        )
    ]

    if normalized_items != data:
        save_sink_targets(normalized_items)

    return normalized_items


def save_sink_targets(items: List[Dict[str, Any]]) -> None:
    _ensure_registry_file()
    with _REGISTRY_LOCK:
        REGISTRY_PATH.write_text(
            json.dumps(items, indent=2, ensure_ascii=False),
            encoding="utf-8",
        )


def list_sink_targets() -> List[Dict[str, Any]]:
    return load_sink_targets()


def create_sink_target(payload: Dict[str, Any]) -> Dict[str, Any]:
    items = load_sink_targets()
    normalized_name = (payload.get("name") or "").strip().lower()
    if any(item["name"].strip().lower() == normalized_name for item in items):
        raise ValueError("Sink target dengan nama tersebut sudah terdaftar")

    item = _normalize_sink_target(payload)
    items.append(item)
    save_sink_targets(items)
    return item


def update_sink_target(sink_target_id: str, payload: Dict[str, Any]) -> Dict[str, Any]:
    items = load_sink_targets()
    normalized_name = (payload.get("name") or "").strip().lower()

    for current in items:
        if current["id"] != sink_target_id:
            continue

        if normalized_name and any(
            item["id"] != sink_target_id and item["name"].strip().lower() == normalized_name
            for item in items
        ):
            raise ValueError("Sink target dengan nama tersebut sudah terdaftar")

        merged = {
            **current,
            **payload,
            "id": current["id"],
            "createdAt": current.get("createdAt"),
        }
        updated = _normalize_sink_target(merged)
        current.update(updated)
        save_sink_targets(items)
        return current

    raise KeyError("Sink target tidak ditemukan")


def get_sink_target(sink_target_id: str) -> Dict[str, Any]:
    for item in load_sink_targets():
        if item["id"] == sink_target_id:
            return item
    raise KeyError("Sink target tidak ditemukan")


def delete_sink_target(sink_target_id: str) -> None:
    items = load_sink_targets()
    remaining_items = [item for item in items if item["id"] != sink_target_id]

    if len(remaining_items) == len(items):
        raise KeyError("Sink target tidak ditemukan")

    save_sink_targets(remaining_items)
