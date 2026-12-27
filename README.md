# kariz

The official KARIZ Queue client for Python. Publish messages, run workers, manage queues, and inspect or redrive dead letters.

- **Python:** 3.9 or newer
- **Transport:** gRPC with TLS; local endpoints use insecure gRPC
- **Delivery:** at least once, with retries and dead-letter support

## Install

```sh
pip install kariz
export KARIZ_API_KEY="YOUR_KARIZ_API_KEY"
```

## Quick start

Create a queue in KARIZ or with `queue.create()` (requires the `queue:create` scope), then publish and consume:

```python
from kariz import Kariz

with Kariz() as kariz:
    queue = kariz.queue("welcome-emails")

    queue.send({"to": "user@example.com", "template": "welcome"})

    def handle(message):
        print(message.data)

    worker = queue.consume(handle, prefetch=10)

    # During shutdown:
    worker.close()
```

Replace the placeholder with your API key; never commit a real key to source control. The queue must exist before publishing or consuming. `Kariz()` reads `KARIZ_API_KEY`, and optionally `KARIZ_URL` (then `KARIZ_QUEUE_URL`), defaulting to `kariz.net:443`.

## Authentication

Assign the scopes your application needs to the API key in the KARIZ platform:

| Operation | Scope |
| --- | --- |
| Publish messages | `queue:publish` |
| Consume messages and settle by ID | `queue:consume` |
| Create a queue | `queue:create` |
| Manage queues and dead letters | `queue:manage` |

## Publishing messages

`send` accepts JSON values, strings, or `bytes`:

```python
from datetime import datetime, timedelta, timezone

result = queue.send(
    {"orderId": "order-42"},
    message_id="order-42",  # Stable ID makes application-level retries idempotent
    group_id="customer-7",  # Messages in a group are delivered one at a time, in order
    delay_seconds=60,       # Or use scheduled_at: datetime.now(timezone.utc) + timedelta(hours=1)
    max_attempts=5,
    headers={"source": "web"},
)

print(result.message_id, result.duplicate)
```

If omitted, `message_id` is generated automatically. The SDK retries transient publish failures using the same ID.

## Consuming messages

Returning from a handler acknowledges the message. Raising retries it; after the queue's maximum attempts, it moves to dead letters. Raise `NonRetryableError` to skip retries:

```python
from kariz import NonRetryableError

def handle(message):
    if not message.data.get("email"):
        raise NonRetryableError("email is required")
    send_email(message.data)

worker = queue.consume(handle, prefetch=10, on_error=print)
```

Delivery is **at least once**: a message can be delivered more than once, so make handlers safe to repeat. Use `message.id` and `message.attempt` to help identify deliveries.

### Lease renewal

Automatic lease renewal is **off by default**. Enable it for handlers that can run longer than the queue's visibility timeout:

```python
worker = queue.consume(
    handle,
    auto_extend_lease=True,
    lease_duration_seconds=60,
)
```

`lease_duration_seconds` should match the queue's `visibility_timeout_seconds`. Without renewal, a long-running handler may still be running when its message is delivered again.

### Manual acknowledgement

Set `auto_ack=False` to settle messages yourself. A successful or failed handler is not automatically acknowledged or rejected:

```python
def handle(message):
    do_work(message.data)
    message.ack()
    # Or: message.nack(retryable=False, error_code="bad_input")

worker = queue.consume(handle, auto_ack=False)
```

Use `message.extend_lease()` to extend a message's lease once. To renew it automatically until settlement, also set `auto_extend_lease=True`. An unsettled message uses a `prefetch` slot; if its lease expires, it can be delivered again. `worker.close()` does not wait for messages left open.

The message methods are also available with the default `auto_ack` behavior. Calling `ack()` twice is harmless. If settlement is performed from another process, use the message ID:

```python
queue.ack(message_id)
queue.nack(message_id, retryable=False, error_code="invalid_message")
queue.extend_lease(message_id)  # returns LeaseResult(accepted, lease_until)
```

Acknowledging by ID can settle a message even after its lease expires and it is delivered elsewhere. Make processing idempotent to avoid unwanted effects.

## Queue management

Queue information, updates, pause/resume, deletion, and dead-letter operations require `queue:manage`. Creating a queue requires `queue:create`.

```python
queue.create()  # Fails with already_exists if the queue exists
stats = queue.info()  # QueueStats with ready, delayed, in_flight, dead_lettered
queue.update(max_attempts=5, visibility_timeout_seconds=120)
queue.pause()
queue.resume()
queue.delete()  # Deletion completes in the background

for item in kariz.queues():
    print(item.name, item.status)
```

`max_attempts` (1–50) is the number of delivery attempts before a message moves to dead letters. `visibility_timeout_seconds` (1–43200) is how long a delivered message is hidden from other workers. Queue updates apply to messages and deliveries made after the change.

### Dead letters

Inspect dead-lettered messages and redrive them for another set of attempts:

```python
for letter in queue.dead_letters():
    print(letter.message_id, letter.last_error_message)

dead = queue.dead_letter("order-42")  # Includes .data and .body
queue.redrive(message_ids=["order-42"])  # Or queue.redrive(all=True)
```

## asyncio

`AsyncKariz` offers the same operations with `await`:

```python
import asyncio
from kariz import AsyncKariz

async def main():
    async with AsyncKariz() as kariz:
        queue = kariz.queue("welcome-emails")
        await queue.send({"to": "user@example.com"})

        async def handle(message):
            print(message.data)

        worker = await queue.consume(handle)
        await worker.close()

asyncio.run(main())
```

## Errors

Errors are `KarizError` instances with a `code`, such as `permission_denied`, `invalid_argument`, `already_exists`, `payload_too_large`, `unavailable`, or `timeout`.

## License

This package is licensed under the [Apache License, Version 2.0](./LICENSE).

## Links

- [KARIZ](https://kariz.net)
- [Source code](https://github.com/karizlabs/kariz-sdk-python)
