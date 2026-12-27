from __future__ import annotations

import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterator, TypedDict

from ..._proto import queue_pb2 as pb
from ...errors import KarizError
from ...transport import RpcTransport, retry_unary
from .codec import encode
from .consumer import ConsumerWorker, Worker
from .management import (
    DeadLetter,
    DeadLetterWithData,
    LeaseResult,
    QueueInfo,
    QueueStats,
    ack_message,
    create_queue,
    delete_queue,
    extend_message_lease,
    get_dead_letter,
    get_queue,
    list_dead_letters,
    nack_message,
    redrive,
    require_message_id,
    update_queue,
)

QUEUE_NAME = re.compile(r"^[A-Za-z0-9._-]{1,80}$")
MAX_DELAY_SECONDS = 94_608_000


class SendOptions(TypedDict, total=False):
    """Options for Queue.send(), matching its keyword arguments in snake_case.

    messageId makes retries safe: sending the same ID with the same content again is
    a no-op; a random one is generated when omitted. groupId delivers messages with
    the same group one at a time, in order. delaySeconds and scheduledAt are mutually
    exclusive. maxAttempts is 1 to 50.
    """

    messageId: str
    groupId: str
    delaySeconds: int
    scheduledAt: datetime
    maxAttempts: int
    headers: dict[str, str]


@dataclass(frozen=True)
class SendResult:
    message_id: str
    duplicate: bool  # True when this message ID was already sent before.


class Queue:
    """Operations on a single KARIZ queue: publish, consume, manage and redrive."""
    def __init__(self, transport: RpcTransport, name: str, track):
        if not QUEUE_NAME.match(name):
            raise KarizError(
                "invalid_argument",
                "queue name must be 1 to 80 characters: letters, digits, dot, underscore, hyphen",
            )
        self._transport = transport
        self.name = name
        self._track = track

    def send(
        self,
        data,
        *,
        message_id: str | None = None,
        group_id: str = "",
        delay_seconds: int = 0,
        scheduled_at: datetime | None = None,
        max_attempts: int | None = None,
        headers: dict[str, str] | None = None,
    ) -> SendResult:
        """Publish a JSON value, string or bytes to the queue.

        Accepts message_id (1 to 255 characters, generated when omitted), group_id,
        delay_seconds (mutually exclusive with scheduled_at), max_attempts and headers.
        Needs queue:publish.
        """
        if delay_seconds and scheduled_at is not None:
            raise KarizError("invalid_argument", "use delaySeconds or scheduledAt, not both")
        if message_id is None:
            message_id = str(uuid.uuid4())
        elif message_id != "":
            require_message_id(message_id)
        if not isinstance(delay_seconds, int) or isinstance(delay_seconds, bool) or not (0 <= delay_seconds <= MAX_DELAY_SECONDS):
            raise KarizError("invalid_argument", f"delaySeconds must be an integer from 0 to {MAX_DELAY_SECONDS}")
        if max_attempts is not None and (not isinstance(max_attempts, int) or isinstance(max_attempts, bool) or not (1 <= max_attempts <= 50)):
            raise KarizError("invalid_argument", "maxAttempts must be an integer from 1 to 50")

        payload, content_type = encode(data)
        request = pb.PublishRequest(
            queue=self.name,
            payload=payload,
            content_type=content_type,
            headers=headers or {},
            message_id=message_id,
            group_id=group_id,
            delay_seconds=delay_seconds,
            max_attempts=max_attempts,
        )
        if scheduled_at is not None:
            if scheduled_at.tzinfo is None:
                scheduled_at = scheduled_at.replace(tzinfo=timezone.utc)
            request.scheduled_at.FromDatetime(scheduled_at)
        response = retry_unary(lambda: self._transport.unary("Publish", request))
        return SendResult(message_id=response.message_id, duplicate=response.duplicate)

    def consume(self, handler, **options) -> Worker:
        """Start consuming messages and return the Worker immediately.

        With auto_ack=True (default), returning from handler acknowledges the message
        and raising retries it (or dead-letters it with NonRetryableError). With
        auto_ack=False, call message.ack() or message.nack() yourself. Options:
        prefetch (1 to 100, default 1), lease_duration_seconds (default 60),
        auto_ack, auto_extend_lease (default False) and on_error. Needs queue:consume.
        """
        worker = ConsumerWorker(
            self._transport,
            self.name,
            handler,
            prefetch=options.get("prefetch", 1),
            auto_ack=options.get("auto_ack", True),
            auto_extend_lease=options.get("auto_extend_lease", False),
            lease_duration_seconds=options.get("lease_duration_seconds", 60),
            on_error=options.get("on_error"),
        ).start()
        self._track(worker)
        return worker

    def worker(self, handler, **options) -> Worker:
        """Alias for consume(), kept for compatibility with earlier Python SDK code."""
        return self.consume(handler, **options)

    def create(self) -> None:
        """Create the queue explicitly. Fails with already_exists when the name is taken. Needs queue:create."""
        create_queue(self._transport, self.name)

    def info(self) -> QueueStats:
        """Return queue configuration and message counts. Needs queue:manage."""
        return get_queue(self._transport, self.name)

    def update(self, **options) -> QueueInfo:
        """Update status ("active"/"paused"), max_attempts (1..50) or visibility_timeout_seconds (1..43200).

        At least one option is required. Needs queue:manage.
        """
        return update_queue(self._transport, self.name, **options)

    def pause(self) -> None:
        """Pause delivery; sending fails while paused and messages stay in the queue. Needs queue:manage."""
        update_queue(self._transport, self.name, status="paused")

    def resume(self) -> None:
        """Resume delivery on a paused queue. Needs queue:manage."""
        update_queue(self._transport, self.name, status="active")

    def delete(self) -> None:
        """Start deletion of the queue and all its messages; it finishes in the background. Needs queue:manage."""
        delete_queue(self._transport, self.name)

    def dead_letters(self, page_size: int = 0) -> Iterator[DeadLetter]:
        """Iterate over dead-lettered messages across all pages. Needs queue:manage."""
        return list_dead_letters(self._transport, self.name, page_size)

    def dead_letter(self, message_id: str) -> DeadLetterWithData:
        """Return one dead letter including its decoded data and raw body. Needs queue:manage."""
        return get_dead_letter(self._transport, self.name, message_id)

    def redrive(self, message_ids=None, *, all: bool = False) -> int:
        """Give dead-lettered messages a new set of attempts. Returns how many were redriven.

        Pass message_ids (chunks of 100) or all=True. Needs queue:manage.
        """
        return redrive(self._transport, self.name, message_ids, all=all)

    def ack(self, message_id: str) -> str:
        """Acknowledge a message by its ID from any process. Returns "acked" or "already_acked". Needs queue:consume."""
        return ack_message(self._transport, self.name, message_id)

    def nack(self, message_id: str, *, retryable: bool = True, error_code: str = "", error_message: str = "") -> bool:
        """Give a message back by ID; retryable=False sends it straight to dead letters.

        Returns False when the message is not in flight. Needs queue:consume.
        """
        return nack_message(
            self._transport,
            self.name,
            message_id,
            retryable=retryable,
            error_code=error_code,
            error_message=error_message,
        )

    def extend_lease(self, message_id: str) -> LeaseResult:
        """Extend the message lease by the queue's visibility timeout once. Needs queue:consume."""
        return extend_message_lease(self._transport, self.name, message_id)
