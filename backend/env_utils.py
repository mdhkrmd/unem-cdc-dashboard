from __future__ import annotations

import os
from pathlib import Path


def load_root_env() -> None:
    root_env_path = Path(__file__).resolve().parent.parent / ".env"
    if not root_env_path.exists():
        return

    for raw_line in root_env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue

        key, value = line.split("=", 1)
        key = key.strip()
        if not key or key in os.environ:
            continue

        os.environ[key] = value.strip().strip('"').strip("'")
