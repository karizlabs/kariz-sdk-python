import asyncio
import os
import socket
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from kariz import AsyncKariz, Kariz
from kariz._proto import queue_pb2 as pb

pytestmark = pytest.mark.skipif(not os.environ.get("KARIZ_API_KEY"), reason="needs a running Queue")


class Proxy:
    def __init__(self, target):
        host, port = target.rsplit(":", 1)
        self.target = (host, int(port))
        self.sockets = []
        self.server = socket.create_server(("127.0.0.1", 0))
        self.url = f"127.0.0.1:{self.server.getsockname()[1]}"
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while True:
            client, _ = self.server.accept()
            upstream = socket.create_connection(self.target)
            self.sockets += [client, upstream]
            for source, sink in ((client, upstream), (upstream, client)):
                threading.Thread(target=self.pipe, args=(source, sink), daemon=True).start()

    def pipe(self, source, sink):
        try:
            while chunk := source.recv(65536):
                sink.sendall(chunk)
        except OSError:
            pass

    def drop(self):
        sockets, self.sockets = self.sockets, []
        for item in sockets:
            try:
                item.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


def name():
    return "py-" + uuid.uuid4().hex[:8]


@pytest.mark.skipif(not os.environ.get("KARIZ_URL", "").startswith("localhost"), reason="local only")
def test_ack_survives_disconnect():
    proxy = Proxy(os.environ["KARIZ_URL"])
    errors, seen = [], []
    with Kariz(url=proxy.url) as client:
        queue = client.queue(name())
        queue.create()
        queue.send(1)

        def handler(message):
            seen.append(message.id)
            if len(seen) == 1:
                proxy.drop()

        worker = queue.consume(handler, on_error=errors.append)
        time.sleep(4)
        queue.send(2)
        time.sleep(3)
        assert worker.close(10)
        info = queue.info()
        assert len(seen) == 2 and len(set(seen)) == 2
        assert info.ready == 0 and info.in_flight == 0


def test_invalid_payload_goes_to_dead_letters():
    with Kariz() as client:
        queue = client.queue(name())
        queue.create()
        client._transport.unary(
            "Publish",
            pb.PublishRequest(queue=queue.name, payload=b"{oops", content_type="application/json", message_id="bad"),
        )
        worker = queue.consume(lambda message: None, on_error=lambda error: None)
        time.sleep(3)
        assert worker.close(10)
        assert [d.message_id for d in queue.dead_letters()] == ["bad"]
        assert queue.dead_letter("bad").last_error_code == "NonRetryableError"


def test_scheduled_at():
    with Kariz() as client:
        queue = client.queue(name())
        queue.create()
        queue.send(1, scheduled_at=datetime.now(timezone.utc) + timedelta(hours=1))
        assert queue.info().delayed == 1


def test_asyncio():
    async def main():
        got = []
        async with AsyncKariz() as client:
            queue = client.queue(name())
            await queue.create()
            for number in range(3):
                await queue.send(number)

            async def handler(message):
                got.append(message.data)

            worker = await queue.consume(handler)
            for _ in range(100):
                if len(got) == 3:
                    break
                await asyncio.sleep(0.1)
            await worker.close(10)
            assert (await queue.info()).ready == 0
        assert sorted(got) == [0, 1, 2]

    asyncio.run(main())
