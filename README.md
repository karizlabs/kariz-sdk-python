# kariz

```bash
pip install kariz
export KARIZ_API_KEY="your-api-key"
```

```python
from kariz import Kariz

with Kariz() as kariz:
    queue = kariz.queue("welcome-emails")
    queue.send({"to": "user@example.com"})
    queue.consume(lambda message: print(message.data))
```

## Long-running jobs

```python
queue.consume(handler, auto_extend_lease=True, lease_duration_seconds=60)
```

Set `lease_duration_seconds` to the visibility timeout of the queue.

## Manage queues and dead letters

```python
queue.update(max_attempts=5, visibility_timeout_seconds=120)
queue.pause()
queue.resume()
print(queue.info().ready)

for letter in queue.dead_letters():
    print(letter.message_id, letter.last_error_message)
queue.redrive(all=True)
```

## asyncio

`AsyncKariz` offers the same methods with `await`.

```python
import asyncio
from kariz import AsyncKariz

async def main():
    async with AsyncKariz() as kariz:
        queue = kariz.queue("welcome-emails")
        await queue.send({"to": "user@example.com"})

        async def handle(message):
            print(message.data)

        await queue.consume(handle)

asyncio.run(main())
```

## Errors and shutdown

```python
worker = queue.worker(handle, on_error=print)
worker.close(timeout=30)
```
