from __future__ import annotations

import random
import threading


def jitter(seconds: float) -> float:
    """Apply the same 0.75x-1.25x jitter used by the Node SDK (input in seconds)."""
    return seconds * (0.75 + random.random() * 0.5)


def sleep(seconds: float, stop: threading.Event | None = None) -> bool:
    """Sleep up to `seconds`, returning early if `stop` is set. Returns True if interrupted."""
    if stop is not None:
        return not stop.wait(max(0.0, seconds))
    threading.Event().wait(max(0.0, seconds))
    return False
