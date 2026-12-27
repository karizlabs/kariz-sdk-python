from __future__ import annotations

import os

from ._proto import queue_pb2_grpc as rpc
from .errors import KarizError
from .services.queue import Queue, Worker, list_queues
from .transport import DEFAULT_URL, RpcTransport


class Kariz:
    """Client for the KARIZ Queue service. Use it as a context manager or call close()."""

    def __init__(self, api_key: str | None = None, url: str | None = None, *, timeout: float = 30.0):
        """Create a client.

        api_key defaults to the KARIZ_API_KEY environment variable. url defaults to
        KARIZ_URL, then KARIZ_QUEUE_URL, then the KARIZ service (kariz.net:443).
        """
        api_key = api_key or os.environ.get("KARIZ_API_KEY")
        if not api_key:
            raise KarizError("unauthenticated", "apiKey is missing: pass it or set KARIZ_API_KEY")
        endpoint = url or os.environ.get("KARIZ_URL") or os.environ.get("KARIZ_QUEUE_URL") or DEFAULT_URL
        self._transport = RpcTransport(endpoint, api_key, rpc.QueueServiceStub)
        self._timeout = timeout
        self._workers: set[Worker] = set()

    def _track(self, worker: Worker) -> None:
        self._workers.add(worker)
        worker.closed.add_done_callback(lambda _: self._workers.discard(worker))

    def queue(self, name: str) -> Queue:
        """Return a handle for the named queue (1 to 80 characters: letters, digits, dot, underscore, hyphen)."""
        return Queue(self._transport, name, self._track)

    def queues(self, page_size: int = 0):
        """List all queues of the project. Needs queue:manage.

        page_size is how many items one request fetches; iteration continues through all pages.
        """
        return list_queues(self._transport, page_size)

    def close(self, timeout: float = 30.0) -> None:
        """Stop all workers of this client, wait for their running handlers, then close the connection."""
        for worker in list(self._workers):
            worker.close(timeout)
        self._transport.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
