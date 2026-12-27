from __future__ import annotations

import json
import logging
import os
import queue as queues
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import grpc

from ._proto import queue_pb2 as pb
from ._proto import queue_pb2_grpc as rpc
from .errors import KarizError, NonRetryableError, from_rpc

log = logging.getLogger("kariz")
DEFAULT_URL = "kariz.net:443"
MAX_BYTES = 6 * 1024 * 1024
TRANSIENT = (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED)


def _channel(url: str) -> grpc.Channel:
    scheme, separator, rest = url.rpartition("://")
    rest = rest.rstrip("/")
    host, _, port = rest.rpartition(":")
    if not port.isdigit():
        host, port = rest, ""
    secure = scheme == "https" if separator else host not in ("localhost", "127.0.0.1", "[::1]")
    target = f"{host}:{port or (443 if secure else 80)}"
    options = [
        ("grpc.max_send_message_length", MAX_BYTES),
        ("grpc.max_receive_message_length", MAX_BYTES),
        ("grpc.keepalive_time_ms", 310_000),
    ]
    if secure:
        return grpc.secure_channel(target, grpc.ssl_channel_credentials(), options)
    return grpc.insecure_channel(target, options)


def _encode(data):
    if isinstance(data, (bytes, bytearray)):
        return bytes(data), "application/octet-stream"
    if isinstance(data, str):
        return data.encode(), "text/plain; charset=utf-8"
    return json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode(), "application/json"


def _decode(payload: bytes, content_type: str):
    if content_type.startswith("application/json"):
        return json.loads(payload)
    if content_type.startswith("text/"):
        return payload.decode()
    return payload


class Kariz:
    def __init__(self, api_key: str | None = None, url: str | None = None, timeout: float = 10.0):
        api_key = api_key or os.environ.get("KARIZ_API_KEY")
        if not api_key:
            raise KarizError("unauthenticated", "Pass api_key or set KARIZ_API_KEY")
        self._channel = _channel(url or os.environ.get("KARIZ_URL") or os.environ.get("KARIZ_QUEUE_URL") or DEFAULT_URL)
        self._stub = rpc.QueueServiceStub(self._channel)
        self._metadata = (("authorization", f"Bearer {api_key}"),)
        self._timeout = timeout
        self._workers: set[Worker] = set()

    def queues(self, page_size: int = 0):
        token = ""
        while True:
            page = self._call("ListQueues", pb.ListQueuesRequest(page_token=token, page_size=page_size))
            yield from page.queues
            token = page.next_page_token
            if not token:
                return

    def queue(self, name: str) -> "Queue":
        return Queue(self, name)

    def close(self) -> None:
        for worker in list(self._workers):
            worker.stop()
            worker.join()
        self._channel.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def _call(self, method: str, request):
        attempts = 3
        for attempt in range(1, attempts + 1):
            try:
                return getattr(self._stub, method)(request, metadata=self._metadata, timeout=self._timeout)
            except grpc.RpcError as error:
                if attempt == attempts or error.code() not in TRANSIENT:
                    raise from_rpc(error) from error
                time.sleep(0.2 * attempt)


class Queue:
    def __init__(self, client: Kariz, name: str):
        self._client = client
        self.name = name

    def create(self) -> None:
        self._client._call("CreateQueue", pb.CreateQueueRequest(name=self.name))

    def send(self, data, *, message_id=None, group_id="", delay_seconds=0, max_attempts=None, headers=None, scheduled_at=None):
        if scheduled_at is not None and scheduled_at.tzinfo is None:
            raise KarizError("invalid_argument", "scheduled_at must include a timezone")
        payload, content_type = _encode(data)
        request = pb.PublishRequest(
            queue=self.name,
            payload=payload,
            content_type=content_type,
            headers=headers or {},
            message_id=message_id or str(uuid.uuid4()),
            group_id=group_id,
            delay_seconds=delay_seconds,
            max_attempts=max_attempts,
        )
        if scheduled_at is not None:
            request.scheduled_at.FromDatetime(scheduled_at)
        return self._client._call("Publish", request)

    def ack(self, message_id: str) -> str:
        return self._client._call("AckMessage", pb.AckMessageRequest(queue=self.name, message_id=message_id)).state

    def nack(self, message_id: str, *, retryable=True, error_code="", error_message="") -> bool:
        request = pb.NackMessageRequest(
            queue=self.name,
            message_id=message_id,
            retryable=retryable,
            error_code=error_code,
            error_message=error_message,
        )
        return self._client._call("NackMessage", request).accepted

    def extend_lease(self, message_id: str) -> bool:
        request = pb.ExtendMessageLeaseRequest(queue=self.name, message_id=message_id)
        return self._client._call("ExtendMessageLease", request).accepted

    def info(self):
        return self._client._call("GetQueue", pb.GetQueueRequest(queue=self.name))

    def update(self, *, status=None, max_attempts=None, visibility_timeout_seconds=None):
        request = pb.UpdateQueueRequest(
            queue=self.name,
            status=status,
            max_attempts=max_attempts,
            visibility_timeout_seconds=visibility_timeout_seconds,
        )
        return self._client._call("UpdateQueue", request)

    def pause(self):
        return self.update(status="paused")

    def resume(self):
        return self.update(status="active")

    def delete(self) -> None:
        self._client._call("DeleteQueue", pb.DeleteQueueRequest(queue=self.name))

    def dead_letters(self, page_size: int = 0):
        token = ""
        while True:
            request = pb.ListDeadLettersRequest(queue=self.name, page_token=token, page_size=page_size)
            page = self._client._call("ListDeadLetters", request)
            yield from page.messages
            token = page.next_page_token
            if not token:
                return

    def dead_letter(self, message_id: str):
        request = pb.GetDeadLetterRequest(queue=self.name, message_id=message_id)
        response = self._client._call("GetDeadLetter", request)
        return response.message, _decode(response.payload, response.message.content_type)

    def redrive(self, message_ids=None, *, all: bool = False) -> int:
        total = 0
        while True:
            request = pb.RedriveDeadLettersRequest(queue=self.name, message_ids=message_ids or [], all=all)
            response = self._client._call("RedriveDeadLetters", request)
            total += response.redriven
            if not (all and response.has_more and response.redriven):
                return total

    def worker(
        self,
        handler,
        *,
        prefetch: int = 1,
        auto_ack: bool = True,
        auto_extend_lease: bool = False,
        lease_duration_seconds: int = 60,
        on_error=None,
    ) -> "Worker":
        interval = max(lease_duration_seconds / 3, 0.5) if auto_extend_lease else None
        return Worker(self, handler, prefetch, auto_ack, interval, on_error)

    def consume(self, handler, **options) -> None:
        worker = self.worker(handler, **options)
        try:
            while worker.is_alive():
                worker.join(0.5)
        except KeyboardInterrupt:
            worker.stop()
            worker.join()
        if worker.error:
            raise worker.error


class Message:
    def __init__(self, queue: Queue, delivery, data):
        self.id = delivery.message_id
        self.attempt = delivery.attempt
        self.group_id = delivery.group_id
        self.headers = dict(delivery.headers)
        self.data = data
        self._queue = queue
        self._settled = False
        self._lock = threading.Lock()

    def extend_lease(self) -> bool:
        with self._lock:
            return not self._settled and self._queue.extend_lease(self.id)

    def ack(self) -> None:
        with self._lock:
            if not self._settled:
                self._queue.ack(self.id)
                self._settled = True

    def nack(self, *, retryable=True, error_code="", error_message="") -> None:
        with self._lock:
            if not self._settled:
                self._queue.nack(
                    self.id,
                    retryable=retryable,
                    error_code=error_code[:200],
                    error_message=error_message[:1000],
                )
                self._settled = True


class Worker(threading.Thread):
    def __init__(self, queue: Queue, handler, prefetch: int, auto_ack: bool, extend_every, on_error):
        super().__init__(daemon=True)
        self._source = queue
        self._client = queue._client
        self._handler = handler
        self._prefetch = prefetch
        self._auto_ack = auto_ack
        self._extend_every = extend_every
        self._on_error = on_error
        self._stopping = threading.Event()
        self._outbox: queues.Queue | None = None
        self._responses = None
        self._pool = ThreadPoolExecutor(max_workers=prefetch)
        self.error: KarizError | None = None
        self._client._workers.add(self)
        self.start()

    def stop(self) -> None:
        if self._stopping.is_set():
            return
        self._stopping.set()
        threading.Thread(target=self._drain, daemon=True).start()

    def close(self, timeout: float | None = 30.0) -> bool:
        self.stop()
        self.join(timeout)
        finished = not self.is_alive()
        if not finished and self._responses is not None:
            self._responses.cancel()
        return finished

    def _drain(self) -> None:
        self._pool.shutdown(wait=True)
        if self._outbox:
            self._outbox.put(None)

    def _report(self, error: Exception) -> None:
        if not self._on_error:
            log.error("worker error", exc_info=error)
            return
        try:
            self._on_error(error)
        except Exception:
            log.exception("on_error failed")

    def run(self) -> None:
        delay = 0.5
        try:
            while not self._stopping.is_set():
                outbox = self._outbox = queues.Queue()
                subscribe = pb.Subscribe(queue=self._source.name, prefetch=self._prefetch)
                outbox.put(pb.ConsumeRequest(subscribe=subscribe))
                try:
                    self._responses = self._client._stub.Consume(
                        iter(outbox.get, None), metadata=self._client._metadata
                    )
                    for response in self._responses:
                        delay = 0.5
                        if response.WhichOneof("event") == "delivery" and not self._stopping.is_set():
                            self._pool.submit(self._handle, response.delivery)
                except grpc.RpcError as error:
                    if self._stopping.is_set():
                        break
                    failure = from_rpc(error)
                    self._report(failure)
                    if error.code() not in (*TRANSIENT, grpc.StatusCode.INTERNAL):
                        self.error = failure
                        return
                finally:
                    outbox.put(None)
                if not self._stopping.wait(delay):
                    delay = min(delay * 2, 10)
        finally:
            self._client._workers.discard(self)

    def _handle(self, delivery) -> None:
        finished = threading.Event()
        try:
            try:
                data = _decode(delivery.payload, delivery.content_type)
            except ValueError as error:
                self._source.nack(delivery.message_id, retryable=False, error_code="invalid_payload", error_message=str(error)[:1000])
                self._report(error)
                return
            message = Message(self._source, delivery, data)
            if self._extend_every:
                threading.Thread(target=self._keep_alive, args=(message, finished), daemon=True).start()
            try:
                self._handler(message)
            except NonRetryableError as error:
                message.nack(retryable=False, error_code="non_retryable", error_message=str(error))
                self._report(error)
            except Exception as error:
                message.nack(error_code=type(error).__name__, error_message=str(error))
                self._report(error)
            else:
                if self._auto_ack:
                    message.ack()
        except Exception as error:
            self._report(error)
        finally:
            finished.set()

    def _keep_alive(self, message: Message, finished: threading.Event) -> None:
        while not finished.wait(self._extend_every):
            try:
                message.extend_lease()
            except KarizError as error:
                self._report(error)
