from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from threading import Lock
from typing import Any, Dict, List, Optional
from uuid import uuid4


BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
REGISTRY_PATH = DATA_DIR / "sink_targets.json"
_REGISTRY_LOCK = Lock()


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


def _normalize_sink_target(item: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "id": item.get("id") or uuid4().hex,
        "name": (item.get("name") or "").strip(),
        "deploymentMode": item.get("deploymentMode") or "managed_connect",
        "connectUrl": _normalize_text(item.get("connectUrl")),
        "bootstrapServers": _normalize_text(item.get("bootstrapServers")),
        "description": _normalize_text(item.get("description")),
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
        if isinstance(item, dict) and (item.get("name") or "").strip()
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
