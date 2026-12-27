from __future__ import annotations

import grpc

KarizErrorCode = str  # One of the codes in ERROR_CODES below.

ERROR_CODES = frozenset(
    {
        "unauthenticated",
        "permission_denied",
        "invalid_argument",
        "not_found",
        "already_exists",
        "failed_precondition",
        "resource_exhausted",
        "unavailable",
        "timeout",
        "payload_too_large",
        "closed",
        "unknown",
    }
)

_CODES = {
    grpc.StatusCode.UNAUTHENTICATED: "unauthenticated",
    grpc.StatusCode.PERMISSION_DENIED: "permission_denied",
    grpc.StatusCode.INVALID_ARGUMENT: "invalid_argument",
    grpc.StatusCode.NOT_FOUND: "not_found",
    grpc.StatusCode.ALREADY_EXISTS: "already_exists",
    grpc.StatusCode.FAILED_PRECONDITION: "failed_precondition",
    grpc.StatusCode.RESOURCE_EXHAUSTED: "resource_exhausted",
    grpc.StatusCode.UNAVAILABLE: "unavailable",
    grpc.StatusCode.DEADLINE_EXCEEDED: "timeout",
}


class KarizError(Exception):
    """SDK error with a `code` from ERROR_CODES and the underlying `cause` when available."""

    def __init__(self, code: KarizErrorCode, message: str, *, cause: BaseException | None = None):
        super().__init__(message)
        self.code = code
        self.cause = cause


class NonRetryableError(Exception):
    """Throw from a handler to send the message to dead letters without retries."""


def from_rpc(error: grpc.RpcError | KarizError | Exception) -> KarizError:
    if isinstance(error, KarizError):
        return error
    status = error.code() if isinstance(error, grpc.RpcError) else None
    code = _CODES.get(status, "unknown") if status is not None else "unknown"
    details = error.details() if isinstance(error, grpc.RpcError) else None
    message = details or str(error) or "request failed"
    return KarizError(code, message, cause=error)
