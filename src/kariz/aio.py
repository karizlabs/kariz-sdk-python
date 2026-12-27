from __future__ import annotations

import asyncio
import functools

from .client import Kariz


async def _run(function, *args, **kwargs):
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(None, functools.partial(function, *args, **kwargs))


class AsyncKariz:
    """Awaitable client for the KARIZ Queue service. Use as an async context manager or call close()."""

    def __init__(self, api_key: str | None = None, url: str | None = None, *, timeout: float = 30.0):
        """Create a client. api_key defaults to KARIZ_API_KEY; url defaults to KARIZ_URL, then KARIZ_QUEUE_URL, then kariz.net:443."""
        self._client = Kariz(api_key, url, timeout=timeout)

    def queue(self, name: str) -> "AsyncQueue":
        """Return an awaitable handle for the named queue."""
        return AsyncQueue(self._client.queue(name))

    async def queues(self, page_size: int = 0):
        """List all queues of the project. Needs queue:manage."""
        iterator = self._client.queues(page_size)
        while True:
            item = await _run(lambda: next(iterator, None))
            if item is None:
                return
            yield item

    async def close(self, timeout: float = 30.0) -> None:
        """Stop all workers of this client, wait for their running handlers, then close the connection."""
        await _run(self._client.close, timeout)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        await self.close()


class AsyncMessage:
    """Awaitable wrapper around a delivered Message."""

    def __init__(self, message):
        self._message = message
        self.id = message.id
        self.data = message.data
        self.body = message.body
        self.content_type = message.content_type
        self.headers = message.headers
        self.attempt = message.attempt
        self.group_id = message.group_id

    async def ack(self) -> None:
        await _run(self._message.ack)

    async def nack(self, **options) -> None:
        await _run(self._message.nack, **options)

    async def extend_lease(self) -> None:
        await _run(self._message.extend_lease)


class AsyncWorker:
    """Awaitable wrapper around a ConsumerWorker; `closed` resolves when it has stopped."""

    def __init__(self, worker):
        self._worker = worker

    @property
    def closed(self):
        return _run(self._worker.closed.result)

    async def close(self, timeout: float = 30.0) -> None:
        await _run(self._worker.close, timeout)


class AsyncQueue:
    """Awaitable wrapper around a Queue."""

    def __init__(self, queue):
        self._queue = queue
        self.name = queue.name

    async def create(self) -> None:
        await _run(self._queue.create)

    async def send(self, data, **options):
        return await _run(self._queue.send, data, **options)

    async def ack(self, message_id: str) -> str:
        return await _run(self._queue.ack, message_id)

    async def nack(self, message_id: str, **options) -> bool:
        return await _run(self._queue.nack, message_id, **options)

    async def extend_lease(self, message_id: str):
        return await _run(self._queue.extend_lease, message_id)

    async def info(self):
        return await _run(self._queue.info)

    async def update(self, **options):
        return await _run(self._queue.update, **options)

    async def pause(self) -> None:
        await _run(self._queue.pause)

    async def resume(self) -> None:
        await _run(self._queue.resume)

    async def delete(self) -> None:
        await _run(self._queue.delete)

    async def dead_letters(self, page_size: int = 0):
        iterator = self._queue.dead_letters(page_size)
        while True:
            item = await _run(lambda: next(iterator, None))
            if item is None:
                return
            yield item

    async def dead_letter(self, message_id: str):
        return await _run(self._queue.dead_letter, message_id)

    async def redrive(self, message_ids=None, *, all: bool = False) -> int:
        return await _run(self._queue.redrive, message_ids, all=all)

    async def consume(self, handler, **options) -> AsyncWorker:
        """Start consuming messages with an async handler and return the AsyncWorker immediately.

        Accepts the same options as Queue.consume().
        """
        loop = asyncio.get_running_loop()

        def run(message):
            asyncio.run_coroutine_threadsafe(handler(AsyncMessage(message)), loop).result()

        return AsyncWorker(self._queue.consume(run, **options))
