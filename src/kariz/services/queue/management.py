from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Iterator, TypedDict

from ..._proto import queue_pb2 as pb
from ...errors import KarizError
from ...transport import RpcTransport, retry_unary
from .codec import decode

QueueStatus = str  # "active", "paused", or "deleting"


class ListOptions(TypedDict, total=False):
    """pageSize is how many items one request fetches; iteration continues through all pages."""

    pageSize: int


class UpdateQueueOptions(TypedDict, total=False):
    """Options for update(): status ("active"/"paused"), maxAttempts (1..50), visibilityTimeoutSeconds (1..43200).

    maxAttempts applies to messages sent after the change; visibilityTimeoutSeconds
    applies to deliveries after the change.
    """

    status: str
    maxAttempts: int
    visibilityTimeoutSeconds: int


class NackOptions(TypedDict, total=False):
    """retryable=False sends the message straight to dead letters. Default True."""

    retryable: bool
    errorCode: str
    errorMessage: str


class RedriveOptions(TypedDict, total=False):
    """Either messageIds (a list of IDs, sent in chunks of 100) or all=True."""

    messageIds: list[str]
    all: bool


@dataclass(frozen=True)
class QueueInfo:
    name: str
    status: QueueStatus
    max_attempts: int
    visibility_timeout_seconds: int
    created_at: datetime


@dataclass(frozen=True)
class QueueStats(QueueInfo):
    """Queue configuration plus message counts.

    ready messages can be delivered now; delayed messages are waiting for a delay,
    a retry backoff or an earlier message of the same group.
    """

    ready: int
    delayed: int
    in_flight: int
    dead_lettered: int


@dataclass(frozen=True)
class DeadLetter:
    message_id: str
    group_id: str
    content_type: str
    payload_size: int
    headers: dict[str, str]
    attempt_count: int
    redrive_count: int
    last_error_code: str
    last_error_message: str
    dead_lettered_at: datetime
    created_at: datetime


@dataclass(frozen=True)
class DeadLetterWithData(DeadLetter):
    """A dead letter with its decoded data (like Message.data) and raw body."""

    data: Any
    body: bytes


@dataclass(frozen=True)
class LeaseResult:
    """Result of extending a message lease: whether it was accepted and until when."""
    accepted: bool
    lease_until: datetime


REDRIVE_CHUNK = 100


def call(transport: RpcTransport, method: str, request):
    return retry_unary(lambda: transport.unary(method, request))


def _invalid(message: str) -> None:
    raise KarizError("invalid_argument", message)


def _ms_to_datetime(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def require_message_id(message_id: str) -> None:
    if not isinstance(message_id, str) or not (1 <= len(message_id) <= 255):
        _invalid("messageId must be 1 to 255 characters")


def _page_size(size: int, maximum: int = 100) -> int:
    if not isinstance(size, int) or isinstance(size, bool) or size < 0 or size > maximum:
        _invalid(f"pageSize must be an integer from 1 to {maximum}")
    return size


def to_info(raw) -> QueueInfo:
    return QueueInfo(
        name=raw.name,
        status=raw.status,
        max_attempts=raw.max_attempts,
        visibility_timeout_seconds=raw.visibility_timeout_seconds,
        created_at=_ms_to_datetime(raw.created_at_unix_ms),
    )


def _letter_kwargs(raw) -> dict[str, Any]:
    return {
        "message_id": raw.message_id,
        "group_id": raw.group_id,
        "content_type": raw.content_type,
        "payload_size": raw.payload_size,
        "headers": dict(raw.headers),
        "attempt_count": raw.attempt_count,
        "redrive_count": raw.redrive_count,
        "last_error_code": raw.last_error_code,
        "last_error_message": raw.last_error_message,
        "dead_lettered_at": _ms_to_datetime(raw.dead_lettered_at_unix_ms),
        "created_at": _ms_to_datetime(raw.created_at_unix_ms),
    }


def to_dead_letter(raw) -> DeadLetter:
    return DeadLetter(**_letter_kwargs(raw))


def create_queue(transport: RpcTransport, name: str) -> None:
    call(transport, "CreateQueue", pb.CreateQueueRequest(name=name))


def get_queue(transport: RpcTransport, name: str) -> QueueStats:
    response = call(transport, "GetQueue", pb.GetQueueRequest(queue=name))
    return QueueStats(
        name=response.queue.name,
        status=response.queue.status,
        max_attempts=response.queue.max_attempts,
        visibility_timeout_seconds=response.queue.visibility_timeout_seconds,
        created_at=_ms_to_datetime(response.queue.created_at_unix_ms),
        ready=response.ready,
        delayed=response.delayed,
        in_flight=response.in_flight,
        dead_lettered=response.dead_lettered,
    )


def update_queue(transport: RpcTransport, name: str, *, status=None, max_attempts=None, visibility_timeout_seconds=None) -> QueueInfo:
    if status is not None and status not in ("active", "paused"):
        _invalid('status must be "active" or "paused"')
    if max_attempts is not None and (not isinstance(max_attempts, int) or isinstance(max_attempts, bool) or not (1 <= max_attempts <= 50)):
        _invalid("maxAttempts must be an integer from 1 to 50")
    if visibility_timeout_seconds is not None and (
        not isinstance(visibility_timeout_seconds, int)
        or isinstance(visibility_timeout_seconds, bool)
        or not (1 <= visibility_timeout_seconds <= 43_200)
    ):
        _invalid("visibilityTimeoutSeconds must be an integer from 1 to 43200")
    if status is None and max_attempts is None and visibility_timeout_seconds is None:
        _invalid("update needs at least one option")
    request = pb.UpdateQueueRequest(
        queue=name,
        status=status,
        max_attempts=max_attempts,
        visibility_timeout_seconds=visibility_timeout_seconds,
    )
    return to_info(call(transport, "UpdateQueue", request))


def delete_queue(transport: RpcTransport, name: str) -> None:
    call(transport, "DeleteQueue", pb.DeleteQueueRequest(queue=name))


def list_queues(transport: RpcTransport, page_size: int = 0) -> Iterator[QueueInfo]:
    size = _page_size(page_size)
    token = ""
    while True:
        response = call(transport, "ListQueues", pb.ListQueuesRequest(page_size=size, page_token=token))
        for item in response.queues:
            yield to_info(item)
        token = response.next_page_token
        if not token:
            return


def list_dead_letters(transport: RpcTransport, name: str, page_size: int = 0) -> Iterator[DeadLetter]:
    size = _page_size(page_size)
    token = ""
    while True:
        response = call(
            transport,
            "ListDeadLetters",
            pb.ListDeadLettersRequest(queue=name, page_size=size, page_token=token),
        )
        for item in response.messages:
            yield to_dead_letter(item)
        token = response.next_page_token
        if not token:
            return


def get_dead_letter(transport: RpcTransport, name: str, message_id: str) -> DeadLetterWithData:
    require_message_id(message_id)
    response = call(transport, "GetDeadLetter", pb.GetDeadLetterRequest(queue=name, message_id=message_id))
    body = bytes(response.payload)
    try:
        data = decode(body, response.message.content_type)
    except (ValueError, UnicodeError):
        data = body
    return DeadLetterWithData(**_letter_kwargs(response.message), data=data, body=body)


def redrive(transport: RpcTransport, name: str, message_ids=None, *, all: bool = False) -> int:
    """Return how many dead-lettered messages were redriven."""
    total = 0
    if all:
        while True:
            response = call(transport, "RedriveDeadLetters", pb.RedriveDeadLettersRequest(queue=name, all=True))
            total += response.redriven
            if not response.has_more or response.redriven == 0:
                return total
    if not isinstance(message_ids, (list, tuple)) or not message_ids:
        _invalid("redrive needs at least one message ID")
    for message_id in message_ids:
        require_message_id(message_id)
    for start in range(0, len(message_ids), REDRIVE_CHUNK):
        chunk = list(message_ids[start : start + REDRIVE_CHUNK])
        response = call(
            transport,
            "RedriveDeadLetters",
            pb.RedriveDeadLettersRequest(queue=name, message_ids=chunk),
        )
        total += response.redriven
    return total


def ack_message(transport: RpcTransport, name: str, message_id: str) -> str:
    """Return "already_acked" when the message was acknowledged before."""
    require_message_id(message_id)
    response = call(transport, "AckMessage", pb.AckMessageRequest(queue=name, message_id=message_id))
    return response.state


def nack_message(
    transport: RpcTransport,
    name: str,
    message_id: str,
    *,
    retryable: bool = True,
    error_code: str = "",
    error_message: str = "",
) -> bool:
    """Return False when the message is not in flight."""
    require_message_id(message_id)
    response = call(
        transport,
        "NackMessage",
        pb.NackMessageRequest(
            queue=name,
            message_id=message_id,
            retryable=retryable,
            error_code=error_code[:200],
            error_message=error_message[:1000],
        ),
    )
    return response.accepted


def extend_message_lease(transport: RpcTransport, name: str, message_id: str) -> LeaseResult:
    require_message_id(message_id)
    response = call(
        transport,
        "ExtendMessageLease",
        pb.ExtendMessageLeaseRequest(queue=name, message_id=message_id),
    )
    return LeaseResult(accepted=response.accepted, lease_until=_ms_to_datetime(response.lease_until_unix_ms))
