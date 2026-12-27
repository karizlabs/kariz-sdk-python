from __future__ import annotations

import asyncio
import functools

from .client import Kariz


async def _run(function, *args, **kwargs):
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(None, functools.partial(function, *args, **kwargs))


class AsyncKariz:
    def __init__(self, api_key: str | None = None, url: str | None = None, timeout: float = 10.0):
        self._client = Kariz(api_key, url, timeout)

    def queue(self, name: str) -> "AsyncQueue":
        return AsyncQueue(self._client.queue(name))

    async def queues(self, page_size: int = 0):
        return await _run(lambda: list(self._client.queues(page_size)))

    async def close(self) -> None:
        await _run(self._client.close)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        await self.close()


class AsyncMessage:
    def __init__(self, message):
        self._message = message
        self.id = message.id
        self.attempt = message.attempt
        self.group_id = message.group_id
        self.headers = message.headers
        self.data = message.data

    async def ack(self):
        await _run(self._message.ack)

    async def nack(self, **options):
        await _run(self._message.nack, **options)

    async def extend_lease(self):
        return await _run(self._message.extend_lease)


class AsyncQueue:
    def __init__(self, queue):
        self._queue = queue
        self.name = queue.name

    def __getattr__(self, attribute):
        if attribute in ("dead_letters",):
            method = getattr(self._queue, attribute)

            async def collect(*args, **kwargs):
                return await _run(lambda: list(method(*args, **kwargs)))

            return collect
        if attribute in (
            "create", "send", "ack", "nack", "extend_lease", "info", "update",
            "pause", "resume", "delete", "dead_letter", "redrive",
        ):
            return functools.partial(_run, getattr(self._queue, attribute))
        raise AttributeError(attribute)

    async def consume(self, handler, **options) -> None:
        loop = asyncio.get_running_loop()

        def run(message):
            asyncio.run_coroutine_threadsafe(handler(AsyncMessage(message)), loop).result()

        worker = self._queue.worker(run, **options)
        try:
            while worker.is_alive():
                await asyncio.sleep(0.2)
        finally:
            worker.stop()
            while worker.is_alive():
                await asyncio.sleep(0.1)
        if worker.error:
            raise worker.error
