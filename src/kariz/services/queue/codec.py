from __future__ import annotations

import json

from ...errors import KarizError

MAX_PAYLOAD_BYTES = 5_000_000


def encode(data) -> tuple[bytes, str]:
    """Encode JSON values, strings or bytes, with the 5 MB payload limit."""
    if isinstance(data, (bytes, bytearray, memoryview)):
        payload, content_type = bytes(data), "application/octet-stream"
    elif isinstance(data, str):
        payload, content_type = data.encode("utf-8"), "text/plain; charset=utf-8"
    elif data is None:
        raise KarizError("invalid_argument", "data cannot be converted to JSON")
    else:
        try:
            text = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
        except (TypeError, ValueError) as error:
            raise KarizError("invalid_argument", "data cannot be converted to JSON", cause=error) from error
        payload, content_type = text.encode("utf-8"), "application/json"
    if len(payload) > MAX_PAYLOAD_BYTES:
        raise KarizError(
            "payload_too_large",
            f"payload is {len(payload)} bytes, the limit is {MAX_PAYLOAD_BYTES}",
        )
    return payload, content_type


def decode(payload: bytes, content_type: str):
    """Decode application/json, +json and text/*; return raw bytes otherwise."""
    kind = content_type.split(";", 1)[0].strip().lower()
    if kind == "application/json" or kind.endswith("+json"):
        return json.loads(payload.decode("utf-8"))
    if kind.startswith("text/"):
        return payload.decode("utf-8")
    return payload
