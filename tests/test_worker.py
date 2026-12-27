import queue as pyq
import threading
import time
import uuid
from concurrent import futures

import grpc
import pytest

from kariz import Kariz, KarizError, NonRetryableError
from kariz._proto import queue_pb2 as pb
from kariz._proto import queue_pb2_grpc as rpc


class FakeQueue(rpc.QueueServiceServicer):
    def __init__(self, close_on_eof=True):
        self.close_on_eof = close_on_eof
        self.lock = threading.Lock()
        self.pending = pyq.Queue()
        self.acked = []
        self.nacked = []
        self.extended = 0
        self.stream_acks = []
        self.stream_nacks = []

    def Publish(self, request, context):
        message_id = request.message_id or uuid.uuid4().hex
        self.pending.put((message_id, request.payload, request.content_type))
        return pb.PublishResponse(message_id=message_id, duplicate=False)

    def AckMessage(self, request, context):
        with self.lock:
            self.acked.append(request.message_id)
        return pb.AckMessageResponse(state="acked")

    def NackMessage(self, request, context):
        with self.lock:
            accepted = request.message_id not in self.acked
            self.nacked.append((request.message_id, request.retryable, request.error_code, request.error_message))
        return pb.NackMessageResponse(accepted=accepted)

    def ExtendMessageLease(self, request, context):
        with self.lock:
            self.extended += 1
        return pb.ExtendMessageLeaseResponse(accepted=True, lease_until_unix_ms=int(time.time() * 1000) + 30_000)

    def Consume(self, request_iterator, context):
        next(request_iterator)
        eof = threading.Event()

        def drain():
            for command in request_iterator:
                kind = command.WhichOneof("command")
                if kind == "ack":
                    with self.lock:
                        self.stream_acks.append(command.ack.delivery_token)
                elif kind == "nack":
                    with self.lock:
                        self.stream_nacks.append(
                            (command.nack.delivery_token, command.nack.retryable, command.nack.error_code, command.nack.error_message)
                        )
            eof.set()

        threading.Thread(target=drain, daemon=True).start()
        while context.is_active() and not (self.close_on_eof and eof.is_set()):
            try:
                message_id, payload, content_type = self.pending.get(timeout=0.05)
            except pyq.Empty:
                continue
            yield pb.ConsumeResponse(
                delivery=pb.Delivery(
                    message_id=message_id,
                    delivery_token="tok-" + message_id,
                    payload=payload,
                    content_type=content_type,
                    attempt=1,
                )
            )


@pytest.fixture
def server():
    fake = FakeQueue()
    grpc_server = grpc.server(futures.ThreadPoolExecutor(max_workers=8))
    rpc.add_QueueServiceServicer_to_server(fake, grpc_server)
    port = grpc_server.add_insecure_port("127.0.0.1:0")
    grpc_server.start()
    yield fake, f"127.0.0.1:{port}"
    grpc_server.stop(0)


def wait_for(check, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(0.02)
    raise AssertionError("timed out")


def test_stream_ack_and_nack(server):
    fake, url = server
    with Kariz(api_key="test", url=url) as client:
        queue = client.queue("test")
        seen = []
        queue.send({"n": 1}, message_id="m1")
        worker = queue.consume(seen.append)
        wait_for(lambda: len(seen) == 1)
        wait_for(lambda: len(fake.stream_acks) == 1)
        assert fake.stream_acks == ["tok-m1"]
        assert worker.close(5)

        queue.send({"n": 2}, message_id="m2")
        worker = queue.consume(lambda m: (_ for _ in ()).throw(ValueError("boom")))
        wait_for(lambda: len(fake.stream_nacks) == 1)
        assert fake.stream_nacks[0] == ("tok-m2", True, "ValueError", "boom")
        assert worker.close(5)

        queue.send({"n": 3}, message_id="m3")
        worker = queue.consume(lambda m: (_ for _ in ()).throw(NonRetryableError("bad")))
        wait_for(lambda: len(fake.stream_nacks) == 2)
        assert fake.stream_nacks[1] == ("tok-m3", False, "NonRetryableError", "bad")
        assert worker.close(5)


def test_manual_settlement_and_auto_ack_off(server):
    fake, url = server
    with Kariz(api_key="test", url=url) as client:
        queue = client.queue("test")
        queue.send("one", message_id="m1")
        errors = []

        def handle(message):
            message.extend_lease()
            message.ack()
            message.ack()
            with pytest.raises(KarizError) as error:
                message.nack()
            assert error.value.code == "failed_precondition"

        worker = queue.consume(handle, auto_ack=False, auto_extend_lease=True, lease_duration_seconds=1.5, on_error=errors.append)
        wait_for(lambda: "m1" in fake.acked)
        assert worker.close(5)
        assert fake.extended >= 1
        assert errors == []

        queue.send("two", message_id="m2")
        errors.clear()
        worker = queue.consume(lambda m: (_ for _ in ()).throw(ValueError("fail")), auto_ack=False, on_error=errors.append)
        wait_for(lambda: len(errors) == 1)
        assert "stays open" in str(errors[0])
        assert len(fake.nacked) == 0 and len(fake.stream_nacks) == 0
        assert worker.close(5)

        assert queue.extend_lease("m1").accepted
        assert queue.ack("m1") == "acked"
        assert queue.nack("m1") is False


def test_close_survives_server_that_keeps_stream_open():
    fake = FakeQueue(close_on_eof=False)
    grpc_server = grpc.server(futures.ThreadPoolExecutor(max_workers=8))
    rpc.add_QueueServiceServicer_to_server(fake, grpc_server)
    port = grpc_server.add_insecure_port("127.0.0.1:0")
    grpc_server.start()
    try:
        client = Kariz(api_key="test", url=f"127.0.0.1:{port}")
        client.queue("q").consume(lambda m: None)
        done = threading.Event()
        threading.Thread(target=lambda: (client.close(timeout=3), done.set()), daemon=True).start()
        assert done.wait(6)
    finally:
        grpc_server.stop(0)
