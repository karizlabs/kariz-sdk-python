import concurrent.futures
import time
from datetime import datetime, timezone

import pytest

from kariz import Kariz, KarizError
from kariz.services.queue.codec import MAX_PAYLOAD_BYTES, decode, encode
from kariz.services.queue.consumer import DeliveryState, is_routine_disconnect
from kariz.transport import parse_target


class FakeTransport:
    def __init__(self, responses=None):
        self.calls = []
        self.responses = responses or {}

    def unary(self, method, request, timeout=30.0):
        self.calls.append((method, request))
        if method in self.responses:
            response = self.responses[method]
            if isinstance(response, Exception):
                raise response
            return response
        return None


def test_codec_round_trips_json_text_and_bytes():
    payload, content_type = encode({"to": "a@b.c"})
    assert content_type == "application/json"
    assert decode(payload, content_type) == {"to": "a@b.c"}

    payload, content_type = encode("hello")
    assert content_type == "text/plain; charset=utf-8"
    assert decode(payload, content_type) == "hello"

    payload, content_type = encode(b"\x00\x01")
    assert content_type == "application/octet-stream"
    assert decode(payload, content_type) == b"\x00\x01"

    assert decode(b'{"a": 1}', "APPLICATION/JSON; charset=utf-8") == {"a": 1}
    assert decode(b'{"a": 1}', "application/vnd.kariz+json") == {"a": 1}


def test_codec_rejects_bad_data_and_oversized_payloads():
    with pytest.raises(KarizError) as error:
        encode(None)
    assert error.value.code == "invalid_argument"

    circular = {}
    circular["self"] = circular
    with pytest.raises(KarizError) as error:
        encode(circular)
    assert error.value.code == "invalid_argument"

    with pytest.raises(KarizError) as error:
        encode(b"x" * (MAX_PAYLOAD_BYTES + 1))
    assert error.value.code == "payload_too_large"


def test_parse_target_uses_tls_except_for_local_addresses():
    assert parse_target("kariz.net:443") == ("kariz.net:443", True)
    assert parse_target("kariz.net") == ("kariz.net:443", True)
    assert parse_target("localhost:3002") == ("localhost:3002", False)
    assert parse_target("https://localhost:3002/") == ("localhost:3002", True)
    assert parse_target("HTTPS://kariz.net/") == ("kariz.net:443", True)
    assert parse_target("http://example.com") == ("example.com:80", False)
    assert parse_target("[::1]:50051") == ("[::1]:50051", False)
    with pytest.raises(KarizError) as error:
        parse_target("  ")
    assert error.value.code == "invalid_argument"


def test_kariz_requires_api_key_and_valid_queue_name(monkeypatch):
    monkeypatch.delenv("KARIZ_API_KEY", raising=False)
    with pytest.raises(KarizError) as error:
        Kariz()
    assert error.value.code == "unauthenticated"

    client = Kariz(api_key="krz_test", url="localhost:1")
    with pytest.raises(KarizError) as error:
        client.queue("bad name")
    assert error.value.code == "invalid_argument"
    assert client.queue("welcome-emails").name == "welcome-emails"
    client.close()


def test_is_routine_disconnect():
    assert is_routine_disconnect("unavailable", 3_600_000)
    assert is_routine_disconnect("unknown", 20_000)
    assert is_routine_disconnect("timeout", 10_000)
    assert not is_routine_disconnect("unavailable", 500)
    assert not is_routine_disconnect("permission_denied", 3_600_000)
    assert not is_routine_disconnect("invalid_argument", 3_600_000)


def test_management_validation():
    client = Kariz(api_key="krz_test", url="localhost:1")
    queue = client.queue("checks")
    with pytest.raises(KarizError) as error:
        queue.update()
    assert error.value.code == "invalid_argument"
    for kwargs in (
        {"max_attempts": 0},
        {"visibility_timeout_seconds": 43_201},
        {"status": "deleting"},
    ):
        with pytest.raises(KarizError) as error:
            queue.update(**kwargs)
        assert error.value.code == "invalid_argument"
    with pytest.raises(KarizError):
        queue.redrive(message_ids=[])
    with pytest.raises(KarizError):
        queue.ack("")
    with pytest.raises(KarizError):
        queue.dead_letter("x" * 256)
    with pytest.raises(KarizError):
        next(queue.dead_letters(page_size=101))
    with pytest.raises(KarizError):
        queue.consume(lambda m: None, prefetch=0)
    with pytest.raises(KarizError):
        queue.consume(lambda m: None, lease_duration_seconds=0)
    with pytest.raises(KarizError):
        queue.send({"a": 1}, delay_seconds=10, scheduled_at=datetime.now(timezone.utc))
    client.close()


def test_delivery_state_settlement():
    transport = FakeTransport()
    state = DeliveryState(
        transport=transport,
        queue="q",
        message_id="m1",
        lease_ms=60_000,
        on_error=lambda error: None,
        extend=lambda: None,
    )
    state.settle("acked", lambda: transport.unary("AckMessage", object())).result()
    # Calling ack again is a no-op.
    state.settle("acked", lambda: transport.unary("AckMessage", object())).result()
    assert len(transport.calls) == 1
    # Nacking an already acked message fails.
    with pytest.raises(KarizError) as error:
        state.settle("nacked", lambda: None).result()
    assert error.value.code == "failed_precondition"

    failed = DeliveryState(
        transport=transport,
        queue="q",
        message_id="m2",
        lease_ms=60_000,
        on_error=lambda error: None,
        extend=lambda: None,
    )
    with pytest.raises(KarizError) as error:
        failed.settle("acked", lambda: (_ for _ in ()).throw(KarizError("failed_precondition", "nope")))
    assert error.value.code == "failed_precondition"
    assert failed.status == "open"
    assert failed.pending is None


def test_delivery_state_waits_for_concurrent_manual_settlement():
    transport = FakeTransport()
    state = DeliveryState(
        transport=transport,
        queue="q",
        message_id="m3",
        lease_ms=60_000,
        on_error=lambda error: None,
        extend=lambda: None,
    )
    gate = concurrent.futures.Future()

    def settle():
        gate.result(timeout=5)
        return state.settle("acked", lambda: transport.unary("AckMessage", object()))

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(settle)
        second = pool.submit(lambda: (time.sleep(0.05), state.settle("acked", lambda: None).result()))
        gate.set_result(True)
        first.result(timeout=5).result(timeout=5)
        second.result(timeout=5)
    assert len(transport.calls) == 1
