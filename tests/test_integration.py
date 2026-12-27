import os
import time
import uuid

import pytest

from kariz import Kariz, KarizError, NonRetryableError

pytestmark = pytest.mark.skipif(not os.environ.get("KARIZ_API_KEY"), reason="needs a running Queue")


@pytest.fixture
def client():
    with Kariz() as instance:
        yield instance


@pytest.fixture
def queue(client):
    q = client.queue("py-" + uuid.uuid4().hex[:8])
    q.create()
    yield q


def wait_for(check, timeout=15.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(0.05)
    raise AssertionError("timed out waiting for condition")


def collect(queue, count, handler=lambda m: None, **options):
    seen = []

    def run(message):
        seen.append(message)
        if len(seen) >= count:
            handler(message)

    worker = queue.consume(run, on_error=lambda error: None, **options)
    wait_for(lambda: len(seen) >= count, 20)
    assert worker.close(10)
    return seen


def test_send_and_receive_types(queue):
    queue.send({"a": "سلام"})
    queue.send("text")
    queue.send(b"\x00\x01")
    got = [m.data for m in collect(queue, 3)]
    assert got == [{"a": "سلام"}, "text", b"\x00\x01"]


def test_duplicate(queue):
    assert not queue.send(1, message_id="x").duplicate
    assert queue.send(1, message_id="x").duplicate
    with pytest.raises(KarizError) as error:
        queue.send(2, message_id="x")
    assert error.value.code == "already_exists"


def test_retry_then_success(queue):
    queue.send(1)

    def fail_first(message):
        if message.attempt == 1:
            raise ValueError("boom")

    assert [m.attempt for m in collect(queue, 2, fail_first)] == [1, 2]


def test_non_retryable(queue):
    queue.send(1, message_id="bad")

    def reject(message):
        raise NonRetryableError("no")

    collect(queue, 1, reject)
    assert queue.dead_letter("bad").last_error_code == "NonRetryableError"


def test_ack_by_id(queue):
    queue.send(1, message_id="later")
    collect(queue, 1, auto_ack=False)
    assert queue.ack("later") == "acked"
    assert queue.ack("later") == "already_acked"
    assert queue.nack("later") is False


def test_bad_key():
    with Kariz(api_key="krz_test_wrong") as instance, pytest.raises(KarizError) as error:
        instance.queue("q").send(1)
    assert error.value.code in ("unauthenticated", "permission_denied")


def test_manage(client, queue):
    updated = queue.update(max_attempts=3, visibility_timeout_seconds=30)
    assert updated.max_attempts == 3
    assert queue.info().max_attempts == 3
    queue.send(1)
    queue.pause()
    with pytest.raises(KarizError) as error:
        queue.send(2)
    assert error.value.code == "failed_precondition"
    assert queue.info().status == "paused"
    assert queue.info().ready == 1
    queue.resume()
    assert len(collect(queue, 1)) == 1
    assert any(q.name == queue.name for q in client.queues())
    queue.delete()


def test_dead_letters(queue):
    queue.send({"n": 1}, message_id="dead")

    def reject(message):
        raise NonRetryableError("broken")

    collect(queue, 1, reject)
    assert [d.message_id for d in queue.dead_letters()] == ["dead"]
    letter = queue.dead_letter("dead")
    assert letter.data == {"n": 1} and letter.last_error_message == "broken"
    assert queue.redrive(message_ids=["dead"]) == 1
    assert collect(queue, 1)[0].data == {"n": 1}


def test_lease_extension(queue):
    queue.update(visibility_timeout_seconds=3)
    queue.send(1)
    attempts = []

    def slow(message):
        attempts.append(message.attempt)
        time.sleep(7)

    worker = queue.consume(slow, prefetch=2, auto_extend_lease=True, lease_duration_seconds=3)
    time.sleep(10)
    worker.close(10)
    assert attempts == [1]
    assert queue.info().in_flight == 0 and queue.info().ready == 0


def test_manual_ack_and_extend(queue):
    queue.update(visibility_timeout_seconds=3)
    queue.send("one", message_id="m1")
    seen = []

    def handle(message):
        seen.append(message.id)
        message.extend_lease()
        message.ack()
        message.ack()  # idempotent
        with pytest.raises(KarizError) as error:
            message.nack()
        assert error.value.code == "failed_precondition"

    worker = queue.consume(handle, auto_ack=False)
    wait_for(lambda: seen)
    assert worker.close(10)
    assert queue.info().ready == 0 and queue.info().in_flight == 0


def test_failure_with_auto_ack_off_stays_open(queue):
    queue.update(visibility_timeout_seconds=2)
    queue.send("a")
    attempts = []
    errors = []

    def handle(message):
        attempts.append(message.attempt)
        if message.attempt == 1:
            raise ValueError("boom")
        message.ack()

    worker = queue.consume(handle, auto_ack=False, on_error=errors.append)
    wait_for(lambda: len(attempts) >= 2, 20)
    assert attempts == [1, 2]
    assert any("stays open" in str(error) for error in errors)
    assert worker.close(10)
