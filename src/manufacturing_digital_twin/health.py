from __future__ import annotations

import time
from pathlib import Path


def touch_heartbeat(path: str | Path) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(str(time.time()), encoding="utf-8")
