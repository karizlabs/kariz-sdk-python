from __future__ import annotations

import logging
import queue as queues
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor

import grpc

from ..._proto import queue_pb2 as pb
from ...errors import KarizError, NonRetryableError, from_rpc
from ...transport import RpcTransport, retry_unary
from ...util import jitter, sleep
from .codec import decode

log = logging.getLogger("kariz")

ROUTINE_SESSION_MS = 10_000
RETRYABLE = frozenset({"unavailable", "permission_denied"})


def is_routine_disconnect(code: str, lived_ms: float) -> bool:
    """A connection that worked for a while and then dropped is reopened without a report."""
    return lived_ms >= ROUTINE_SESSION_MS and code in ("unavailable", "unknown", "timeout")


class LeaseKeeper:
    def __init__(self, extend, lease_ms: float, on_error, on_lost):
        self._extend = extend
        self._lease_ms = lease_ms
        self._on_error = on_error
        self._on_lost = on_lost
        self._expires_at = time.monotonic() * 1000 + lease_ms
        self._stop = threading.Event()
        threading.Thread(target=self._run, name="kariz-lease", daemon=True).start()

    def _run(self) -> None:
        while not self._stop.is_set():
            wait = max(0.5, (self._expires_at - self._lease_ms / 3 - time.monotonic() * 1000) / 1000)
            if self._stop.wait(wait):
                return
            try:
                result = self._extend()
                if self._stop.is_set():
                    return
                if not result.accepted:
                    self._on_lost()
                    return
                self._expires_at += self._lease_ms
            except Exception as error:
                if self._stop.is_set():
                    return
                self._on_error(from_rpc(error))

    def stop(self) -> None:
        self._stop.set()


class DeliveryState:
    def __init__(self, *, transport: RpcTransport, queue: str, message_id: str, lease_ms: float, on_error, extend=None):
        self.transport = transport
        self.queue = queue
        self.message_id = message_id
        self.lease_ms = lease_ms
        self.on_error = on_error
        self.extend = extend
        self.status = "open"
        self.pending: Future | None = None
        self.keeper: LeaseKeeper | None = None
        self.handler_running = True
        self._lock = threading.Lock()

    def settle(self, target: str, run) -> Future:
        with self._lock:
            if self.status == target:
                return self.pending
            if self.status != "open":
                future: Future = Future()
                future.set_exception(KarizError("failed_precondition", f"the message was already {self.status}"))
                return future
            self.status = target
            future = Future()
            self.pending = future
        self.stop_keeper()
        try:
            run()
        except Exception as error:
            with self._lock:
                self.status = "open"
                self.pending = None
            failure = from_rpc(error)
            future.set_exception(failure)
            raise failure from error
        future.set_result(None)
        return future

    def stop_keeper(self) -> None:
        with self._lock:
            keeper = self.keeper
            self.keeper = None
        if keeper is not None:
            keeper.stop()

    def unary_with_retry(self, method: str, request):
        return retry_unary(
            lambda: self.transport.unary(method, request),
            attempts=5,
            base_seconds=0.3,
        )


class Message:
    """A single delivered message.

    data is decoded from body according to content_type (JSON is parsed, text is a
    string, anything else is bytes). attempt is 1 on the first delivery.
    """

    def __init__(self, *, id: str, data, body: bytes, content_type: str, headers: dict[str, str], attempt: int, group_id: str, state: DeliveryState):
        self.id = id
        self.data = data
        self.body = body
        self.content_type = content_type
        self.headers = headers
        self.attempt = attempt
        self.group_id = group_id
        self._state = state

    def ack(self) -> None:
        """Acknowledge the message. Calling it again is a no-op; raises if already nacked."""
        state = self._state
        request = pb.AckMessageRequest(queue=state.queue, message_id=state.message_id)
        state.settle("acked", lambda: state.unary_with_retry("AckMessage", request)).result()

    def nack(self, *, retryable: bool = True, error_code: str = "", error_message: str = "") -> None:
        """Give the message back: retry it, or with retryable=False send it to dead letters."""
        state = self._state
        request = pb.NackMessageRequest(
            queue=state.queue,
            message_id=state.message_id,
            retryable=retryable,
            error_code=error_code[:200],
            error_message=error_message[:1000],
        )

        def run():
            response = state.unary_with_retry("NackMessage", request)
            if not response.accepted:
                raise KarizError("failed_precondition", "the message is not in flight")

        state.settle("nacked", run).result()

    def extend_lease(self) -> None:
        """Add the queue's visibility timeout to the lease once. Raises if no longer in flight."""
        state = self._state
        if state.status != "open":
            raise KarizError("failed_precondition", f"the message was already {state.status}")
        request = pb.ExtendMessageLeaseRequest(queue=state.queue, message_id=state.message_id)
        response = state.unary_with_retry("ExtendMessageLease", request)
        if not response.accepted:
            raise KarizError("failed_precondition", "the message is not in flight or its lease has expired")


class ConsumerWorker:
    """Runs a handler for deliveries on a queue.

    With auto_ack=True (default), returning normally acknowledges the message and
    raising retries it (or dead-letters it with NonRetryableError). With auto_ack=False,
    the SDK never settles for you: call message.ack()/message.nack() in the handler or
    later, or queue.ack(id) from any process. An unsettled message keeps its prefetch
    slot and returns to the queue if its lease is not renewed.

    Options: prefetch (1 to 100, default 1), lease_duration_seconds (expected queue
    lease duration, default 60), auto_ack, auto_extend_lease (renews the lease until
    settlement, default False), and on_error for connection and settlement warnings.
    The `closed` Future resolves when the worker has stopped.
    """

    def __init__(
        self,
        transport: RpcTransport,
        queue: str,
        handler,
        *,
        prefetch: int = 1,
        auto_ack: bool = True,
        auto_extend_lease: bool = False,
        lease_duration_seconds: float = 60,
        on_error=None,
    ):
        if not isinstance(prefetch, int) or isinstance(prefetch, bool) or not (1 <= prefetch <= 100):
            raise KarizError("invalid_argument", "prefetch must be an integer from 1 to 100")
        if not (lease_duration_seconds >= 1):
            raise KarizError("invalid_argument", "leaseDurationSeconds must be at least 1")
        self._transport = transport
        self._queue = queue
        self._handler = handler
        self._prefetch = prefetch
        self._auto_ack = auto_ack
        self._auto_extend_lease = auto_extend_lease
        self._lease_ms = lease_duration_seconds * 1000
        self._on_error = on_error or (lambda error: log.error("worker error: %s", error))

        self._closing = False
        self._close_lock = threading.Lock()
        self._close_started = False
        self._close_future: Future | None = None
        self._abort = threading.Event()
        self._loop_done = threading.Event()
        self._outbox: queues.Queue | None = None
        self._responses = None
        self._stream_alive = threading.Event()
        self._loop_thread: threading.Thread | None = None
        self._pool = ThreadPoolExecutor(max_workers=prefetch, thread_name_prefix="kariz-consumer")
        self._inflight = 0
        self._idle = threading.Condition()
        self._keepers: set[LeaseKeeper] = set()
        self._keepers_lock = threading.Lock()
        self.closed: Future = Future()
        self.error: KarizError | None = None

    def start(self) -> "ConsumerWorker":
        if self._loop_thread is None:
            self._loop_thread = threading.Thread(target=self._run, name="kariz-consumer-loop", daemon=True)
            self._loop_thread.start()
        return self

    def close(self, timeout: float = 30.0) -> bool:
        """Finish running handlers (up to timeout seconds, default 30), then disconnect."""
        with self._close_lock:
            if not self._close_started:
                self._close_started = True
                self._close_future = Future()
                try:
                    self._shutdown(timeout)
                    self._close_future.set_result(True)
                except Exception as error:
                    self._close_future.set_exception(error)
                    raise
            future = self._close_future
        return future.result(timeout=None)

    def _shutdown(self, timeout: float) -> None:
        deadline = time.monotonic() + max(0.0, timeout)
        with self._idle:
            self._closing = True
            while self._inflight > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._idle.wait(remaining)
        with self._keepers_lock:
            keepers = list(self._keepers)
        for keeper in keepers:
            keeper.stop()
        self._abort.set()
        outbox = self._outbox
        if outbox is not None:
            outbox.put(None)
        self._loop_done.wait(2.0)
        if not self._loop_done.is_set() and self._responses is not None:
            self._responses.cancel()
        if self._loop_thread is not None:
            self._loop_thread.join()
        if not self.closed.done():
            self.closed.set_result(None)

    # Compatibility helpers for thread-style shutdown.
    def stop(self) -> None:
        threading.Thread(target=self.close, name="kariz-worker-stop", daemon=True).start()

    def join(self, timeout: float | None = None) -> bool:
        try:
            self.closed.result(timeout=timeout)
            return True
        except Exception:
            return False

    def is_alive(self) -> bool:
        return not self.closed.done()

    def _report(self, error) -> None:
        if self._closing and isinstance(error, KarizError) and error.code == "unknown":
            return
        try:
            self._on_error(error if isinstance(error, Exception) else Exception(str(error)))
        except Exception:
            log.exception("on_error failed")

    def _run(self) -> None:
        delay = 0.5
        try:
            while not self._closing:
                started = time.monotonic() * 1000
                received = False
                try:
                    received = self._session()
                except grpc.RpcError as error:
                    failure = from_rpc(error)
                    elapsed = time.monotonic() * 1000 - started
                    if not self._closing and not is_routine_disconnect(failure.code, elapsed):
                        self._report(failure)
                    if failure.code == "invalid_argument":
                        self.error = failure
                        self._closing = True
                        break
                except Exception as error:
                    if not self._closing:
                        self._report(from_rpc(error))
                if self._closing:
                    break
                if received or time.monotonic() * 1000 - started > ROUTINE_SESSION_MS:
                    delay = 0.5
                sleep(jitter(delay), self._abort)
                delay = min(delay * 2, 15.0)
        finally:
            self._pool.shutdown(wait=False)
            self._loop_done.set()
            if not self.closed.done():
                self.closed.set_result(None)

    def _session(self) -> bool:
        outbox = self._outbox = queues.Queue()
        self._stream_alive.set()
        outbox.put(pb.ConsumeRequest(subscribe=pb.Subscribe(queue=self._queue, prefetch=self._prefetch)))
        received = False
        try:
            self._responses = self._transport.stub.Consume(
                iter(outbox.get, None), metadata=self._transport.metadata
            )
            for response in self._responses:
                received = True
                self._on_event(response, outbox)
        finally:
            self._stream_alive.clear()
            outbox.put(None)
        return received

    def _on_event(self, response, outbox) -> None:
        event = response.WhichOneof("event")
        if event == "delivery":
            self._on_delivery(response.delivery, outbox)
        elif event in ("ack_result", "nack_result"):
            result = getattr(response, event)
            if not result.accepted:
                self._report(
                    KarizError(
                        "failed_precondition",
                        "the server did not accept the settlement: the message lease had expired",
                    )
                )

    def _finish_delivery(self) -> None:
        with self._idle:
            self._inflight -= 1
            if self._inflight == 0:
                self._idle.notify_all()

    def _on_delivery(self, delivery, outbox) -> None:
        with self._idle:
            if self._closing:
                self._nack(outbox, delivery, True, "worker_closing", "worker is shutting down")
                return
            self._inflight += 1
        try:
            self._pool.submit(self._process, delivery, outbox).add_done_callback(lambda _: self._finish_delivery())
        except RuntimeError:
            self._finish_delivery()

    def _to_message(self, delivery, state: DeliveryState) -> Message:
        body = bytes(delivery.payload)
        try:
            data = decode(body, delivery.content_type)
        except (ValueError, UnicodeError) as error:
            raise NonRetryableError("payload is not valid for its content type") from error
        return Message(
            id=delivery.message_id,
            data=data,
            body=body,
            content_type=delivery.content_type,
            headers=dict(delivery.headers),
            attempt=delivery.attempt,
            group_id=delivery.group_id,
            state=state,
        )

    def _process(self, delivery, outbox) -> None:
        state = DeliveryState(
            transport=self._transport,
            queue=self._queue,
            message_id=delivery.message_id,
            lease_ms=self._lease_ms,
            on_error=self._report,
            extend=lambda: retry_unary(
                lambda: self._transport.unary(
                    "ExtendMessageLease",
                    pb.ExtendMessageLeaseRequest(queue=self._queue, message_id=delivery.message_id),
                ),
                attempts=5,
                base_seconds=0.3,
            ),
        )
        if self._auto_extend_lease:
            def on_lost():
                if state.handler_running:
                    self._report(
                        KarizError("failed_precondition", "lease was lost; the message may be processed again")
                    )
                state.stop_keeper()

            keeper = LeaseKeeper(state.extend, self._lease_ms, self._report, on_lost)
            state.keeper = keeper
            with self._keepers_lock:
                self._keepers.add(keeper)
        failure = None
        succeeded = False
        try:
            message = self._to_message(delivery, state)
            self._handler(message)
            succeeded = True
        except Exception as error:
            failure = error
        state.handler_running = False
        if state.pending is not None:
            try:
                state.pending.result()
            except Exception:
                pass

        if not self._auto_ack:
            if not succeeded:
                state.stop_keeper()
                error = Exception(
                    f"handler for message {delivery.message_id} failed and autoAck is off, so the message stays open: {failure}"
                )
                error.__cause__ = failure
                self._report(error)
            return

        state.stop_keeper()
        if state.status != "open":
            if not succeeded:
                self._report(failure)
            return
        if succeeded:
            self._ack(outbox, delivery)
            return
        retryable = not isinstance(failure, NonRetryableError)
        name = type(failure).__name__[:200]
        text = str(failure)[:1000]
        self._nack(outbox, delivery, retryable, name, text)

    def _write_on_stream(self, outbox, command) -> bool:
        if self._closing or not self._stream_alive.is_set() or self._outbox is not outbox:
            return False
        try:
            outbox.put(command)
            return True
        except Exception:
            return False

    def _unary_with_retry(self, method: str, request):
        return retry_unary(lambda: self._transport.unary(method, request), attempts=5, base_seconds=0.3)

    def _ack(self, outbox, delivery) -> None:
        command = pb.ConsumeRequest(ack=pb.Ack(delivery_token=delivery.delivery_token))
        if self._write_on_stream(outbox, command):
            return
        request = pb.AckMessageRequest(queue=self._queue, message_id=delivery.message_id)
        try:
            self._unary_with_retry("AckMessage", request)
        except Exception as error:
            self._report(from_rpc(error))

    def _nack(self, outbox, delivery, retryable: bool, error_code: str, error_message: str) -> None:
        command = pb.ConsumeRequest(
            nack=pb.Nack(
                delivery_token=delivery.delivery_token,
                retryable=retryable,
                error_code=error_code[:200],
                error_message=error_message[:1000],
            )
        )
        if self._write_on_stream(outbox, command):
            return
        request = pb.NackMessageRequest(
            queue=self._queue,
            message_id=delivery.message_id,
            retryable=retryable,
            error_code=error_code[:200],
            error_message=error_message[:1000],
        )
        try:
            self._unary_with_retry("NackMessage", request)
        except Exception as error:
            self._report(from_rpc(error))


Worker = ConsumerWorker
