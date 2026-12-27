from __future__ import annotations

import re

import grpc

from .errors import KarizError, from_rpc
from .util import jitter, sleep

DEFAULT_URL = "kariz.net:443"
MAX_MESSAGE_BYTES = 6 * 1024 * 1024

# A key created a moment ago may not have reached Queue yet, and Queue answers
# permission_denied for unknown keys.
RETRYABLE = frozenset({"unavailable", "permission_denied"})

_SCHEME = re.compile(r"^(https?)://", re.IGNORECASE)
_PORT = re.compile(r":\d+$")


def parse_target(url: str) -> tuple[str, bool]:
    """Return (target, secure), using TLS except for local endpoints."""
    rest = url.strip()
    match = _SCHEME.match(rest)
    scheme = match.group(1).lower() if match else None
    if match:
        rest = rest[match.end() :]
    rest = rest.rstrip("/")
    if not rest:
        raise KarizError("invalid_argument", "url is empty")
    host = rest[: rest.index("]") + 1] if rest.startswith("[") else rest.split(":", 1)[0]
    local = host in ("localhost", "127.0.0.1", "[::1]")
    secure = scheme == "https" if scheme else not local
    if not _PORT.search(rest):
        rest += ":443" if secure else ":80"
    return rest, secure


class RpcTransport:
    def __init__(self, url: str, api_key: str, stub_type):
        target, secure = parse_target(url)
        options = [
            ("grpc.max_receive_message_length", MAX_MESSAGE_BYTES),
            ("grpc.max_send_message_length", MAX_MESSAGE_BYTES),
            ("grpc.keepalive_time_ms", 310_000),
            ("grpc.keepalive_timeout_ms", 20_000),
            ("grpc.primary_user_agent", "kariz-sdk-python"),
        ]
        channel = (
            grpc.secure_channel(target, grpc.ssl_channel_credentials(), options)
            if secure
            else grpc.insecure_channel(target, options)
        )
        self._channel = channel
        self._stub = stub_type(channel)
        self._metadata = (("authorization", f"Bearer {api_key}"),)

    @property
    def stub(self):
        return self._stub

    @property
    def metadata(self):
        return self._metadata

    def unary(self, method: str, request, timeout: float = 30.0):
        call = getattr(self._stub, method, None)
        if call is None:
            raise KarizError("invalid_argument", f"unknown RPC method: {method}")
        try:
            return call(request, metadata=self._metadata, timeout=timeout)
        except grpc.RpcError as error:
            raise from_rpc(error) from error

    def close(self) -> None:
        self._channel.close()


def retry_unary(call, *, attempts: int = 4, base_seconds: float = 0.2):
    """Retry retryable unary RPCs with exponential backoff and jitter."""
    for attempt in range(1, attempts + 1):
        try:
            return call()
        except KarizError as error:
            if error.code not in RETRYABLE or attempt >= attempts:
                raise
            sleep(jitter(base_seconds * 2 ** (attempt - 1)))
