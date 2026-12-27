import os
import threading
import time
import uuid

import pytest

from kariz import Kariz, KarizError, NonRetryableError

pytestmark = pytest.mark.skipif(not os.environ.get("KARIZ_API_KEY"), reason="needs a running Queue")


@pytest.fixture
def queue():
    with Kariz() as client:
        q = client.queue("py-" + uuid.uuid4().hex[:8])
        q.create()
        yield q


def collect(queue, count, handler=lambda m: None, **options):
    seen, done = [], threading.Event()

    def run(message):
        seen.append(message)
        if len(seen) >= count:
            done.set()
        handler(message)

    worker = queue.worker(run, **options)
    assert done.wait(20)
    worker.stop()
    worker.join(10)
    assert not worker.is_alive()
    return seen


def test_send_and_receive_types(queue):
    for data in ({"a": "سلام"}, "text", b"\x00\x01"):
        queue.send(data)
    got = [m.data for m in collect(queue, 3)]
    assert got == [{"a": "سلام"}, "text", b"\x00\x01"]


def test_duplicate(queue):
    assert not queue.send(1, message_id="x").duplicate
    assert queue.send(1, message_id="x").duplicate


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


def test_ack_by_id(queue):
    queue.send(1, message_id="later")
    collect(queue, 1, auto_ack=False)
    assert queue.ack("later") == "acked"
    assert queue.ack("later") == "already_acked"


def test_bad_key():
    with Kariz(api_key="krz_test_wrong") as client, pytest.raises(KarizError) as error:
        client.queue("q").send(1)
    assert error.value.code in ("unauthenticated", "permission_denied")


def test_manage(queue):
    queue.update(max_attempts=3, visibility_timeout_seconds=30)
    assert queue.info().queue.max_attempts == 3
    queue.send(1)
    queue.pause()
    with pytest.raises(KarizError) as error:
        queue.send(2)
    assert error.value.code == "failed_precondition"
    assert queue.info().queue.status == "paused"
    assert queue.info().ready == 1
    queue.resume()
    assert len(collect(queue, 1)) == 1
    with Kariz() as client:
        assert any(q.name == queue.name for q in client.queues())
    queue.delete()


def test_dead_letters(queue):
    queue.send({"n": 1}, message_id="dead")

    def reject(message):
        raise NonRetryableError("broken")

    collect(queue, 1, reject)
    assert [d.message_id for d in queue.dead_letters()] == ["dead"]
    letter, data = queue.dead_letter("dead")
    assert data == {"n": 1} and letter.last_error_message == "broken"
    assert queue.redrive(["dead"]) == 1
    assert collect(queue, 1)[0].data == {"n": 1}


def test_lease_extension(queue):
    queue.update(visibility_timeout_seconds=3)
    queue.send(1)
    attempts = []

    def slow(message):
        attempts.append(message.attempt)
        time.sleep(7)

    worker = queue.worker(slow, prefetch=2, auto_extend_lease=True, lease_duration_seconds=3)
    time.sleep(10)
    worker.stop()
    worker.join(10)
    assert attempts == [1]
    assert queue.info().in_flight == 0 and queue.info().ready == 0
