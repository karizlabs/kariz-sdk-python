from __future__ import annotations

import os

from ._proto import queue_pb2_grpc as rpc
from .errors import KarizError
from .services.queue import Queue, Worker, list_queues
from .transport import DEFAULT_URL, RpcTransport


class Kariz:
    def __init__(self, api_key: str | None = None, url: str | None = None, *, timeout: float = 30.0):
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
        return Queue(self._transport, name, self._track)

    def queues(self, page_size: int = 0):
        return list_queues(self._transport, page_size)

    def close(self, timeout: float = 30.0) -> None:
        for worker in list(self._workers):
            worker.close(timeout)
        self._transport.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
