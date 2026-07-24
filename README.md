# messagebus

Provider-agnostic core for a message-bus envelope contract shared across
languages (this is the Python binding; see
[`message-bus-golang`](https://github.com/JinishBhardwaj/message-bus-golang)
for the Go binding). This package defines:

- the wire envelope shape (`messagebus.envelope.v1.Envelope`, a **protobuf**
  contract published by the
  [`message-bus-contracts`](https://github.com/JinishBhardwaj/message-bus-contracts)
  repo's `envelope/` artifact) and its (de)serialization
  (`src/messagebus/codec.py`),
- the `Message` type,
- the `Publisher` / `Consumer` abstractions and the `HandlerRegistry`
  message-type-keyed dispatch seam,
- typed handler-registration and typed publish (`messagebus.typed`),
- request/response RPC over reply queues (`messagebus.rpc`), and
- the retry / ack / dead-letter semantics contract,

with **no dependency on any broker SDK** in the core package. Provider
adapters (e.g. the RabbitMQ adapter, built on `aio-pika`) are separate,
optional extras layered on top of this core.

The wire contract is protobuf, not JSON: every envelope this package
produces or consumes is a `messagebus.envelope.v1.Envelope` message (see
`src/messagebus/codec.py`'s module docstring for the encode/decode
contract, and [`docs/envelope.md`](docs/envelope.md) for a prose companion
to the `.proto` file). There is no JSON envelope format, past or present,
described by this README.

## Install

Requires **Python >= 3.12**.

```bash
# Core only: envelope, Message, Publisher/Consumer protocols, no broker SDK.
pip install messagebus

# Core + the RabbitMQ adapter (pulls in aio-pika, an async AMQP client).
pip install "messagebus[rabbitmq]"
```

The RabbitMQ adapter is `asyncio`-based (`aio-pika`), so every adapter
method below is a coroutine and must be `await`ed from an `async def`.

If you import `messagebus.rabbitmq` without having installed the
`rabbitmq` extra, you get a clear, actionable
`messagebus.rabbitmq.RabbitMQExtraNotInstalledError` (an `ImportError`
subclass) telling you to `pip install "messagebus[rabbitmq]"`, rather than
a bare `ModuleNotFoundError: No module named 'aio_pika'` several frames
deep inside some submodule.

## Core concepts

- **`Message`** -- the in-memory envelope: `id`, `message_type` (the
  payload's fully-qualified protobuf message name), `payload`
  (a `google.protobuf.Any`), `created_at`, plus the optional `provider`,
  `reply_to`, `correlation_id`, `headers`, and `dead_letter` fields. See
  `src/messagebus/message.py`.
- **`Publisher.publish(routing_key, message)`** / **`Consumer.consume(sources,
  registry, *, max_retries=...)`** -- the provider-agnostic publish/consume
  abstractions. `Consumer.consume` takes a *sequence* of sources to consume
  from concurrently in one call, and a `HandlerRegistry` rather than a
  single fixed handler: each decoded message is dispatched to whichever
  handler is registered for its `message_type`.
- **`messagebus.typed`** -- the typed layer almost every application uses
  instead of building `Message`/`HandlerRegistry` entries by hand: register
  a handler for a concrete protobuf message *class*, and publish a concrete
  message instance directly.
- **`messagebus.rpc`** -- request/response call semantics on top of the
  above: a typed `call`, an `ErrorResponse`-based error channel, and
  `register_rpc_handler` for the responder side.

## Two ways to wire up a bus

Both paths end up with the same three provider-agnostic abstractions:
`messagebus.connection.Connection`, `messagebus.publisher.Publisher`, and
`messagebus.consumer.Consumer`. Choose whichever fits your composition
root:

- the **direct, typed RabbitMQ constructor** path, if you already know
  you're using RabbitMQ and want a concretely-typed `RabbitMQConnection`
  to construct against, or
- the **config-driven `create_message_bus`** path, if you want your
  composition root to depend only on `messagebus`/`messagebus.factory`
  and select the provider via a small, opaque config value (e.g. parsed
  from a JSON/YAML settings file) rather than importing a concrete
  adapter type.

### 1. Direct typed RabbitMQ constructor, with typed register/publish

```python
import asyncio

from google.protobuf import wrappers_pb2

from messagebus.rabbitmq import RabbitMQConnection, RabbitMQConsumer, RabbitMQPublisher
from messagebus.rabbitmq.config import Config
from messagebus.typed import Registry, publish, register


async def main() -> None:
    # retry_ttls (below) is omitted here, so this source gets the adapter's
    # built-in default tiered-retry schedule -- pass your own
    # `retry_ttls=(timedelta(...), ...)` to configure however many stages,
    # with whatever TTLs, your application needs; see "Semantics" below.
    config = Config(url="amqp://guest:guest@localhost:5672/")
    connection = RabbitMQConnection(config.url)
    await connection.connect()

    publisher = RabbitMQPublisher(connection, config)
    consumer = RabbitMQConsumer(connection, config)

    # A HandlerRegistry maps a concrete protobuf message *class* to a typed
    # handler that receives an already-unpacked instance of that class --
    # never the raw envelope Message with its opaque `payload` Any.
    registry = Registry()

    async def on_order_created(order: wrappers_pb2.StringValue) -> None:
        print("received order", order.value)

    register(registry, wrappers_pb2.StringValue, on_order_created)

    # consume() takes a SEQUENCE of sources to consume from concurrently in
    # one call, plus the registry that resolves a handler per message_type.
    consume_task = asyncio.create_task(
        consumer.consume(["orders.created"], registry, max_retries=3)
    )

    # publish() builds the envelope for you: fresh id, created_at, and a
    # message_type derived from the concrete message class -- the exact FQN
    # `register` above used, so publisher and consumer always agree.
    await publish(publisher, "orders.created", wrappers_pb2.StringValue(value="A-1029"))

    await asyncio.sleep(1)
    await consumer.close()
    await consume_task
    await publisher.close()
    await connection.close()


asyncio.run(main())
```

`messagebus.rabbitmq.create_connection`/`create_publisher`/`create_consumer`
(`messagebus.rabbitmq.factory`) are equivalent, slightly more DI-friendly
constructors from a single `Config` if you prefer not to call `connect()`
yourself; see their docstrings.

### 2. Config-driven `create_message_bus`

Use this path when your composition root wants to select a provider by
name (e.g. from a config file) without ever importing a concrete adapter
type:

```python
import asyncio

from messagebus.factory import ProviderConfig, create_message_bus
import messagebus.rabbitmq  # registers "rabbitmq" -- see below


async def main() -> None:
    messagebus.rabbitmq.register()

    connection, publisher, consumer = create_message_bus(
        ProviderConfig(
            provider="rabbitmq",
            options={
                "url": "amqp://guest:guest@localhost:5672/",
                "retry_ttls_ms": [300_000, 3_600_000, 21_600_000],
                "reconnect_delay_ms": 2000,
                "prefetch": 16,
            },
        )
    )

    await connection.connect()
    try:
        # use `publisher`/`consumer` as the core Publisher/Consumer
        # protocols -- no messagebus.rabbitmq import needed from here on.
        ...
    finally:
        await connection.close()


asyncio.run(main())
```

`create_message_bus` returns unconnected `(Connection, Publisher,
Consumer)` instances -- it performs no I/O itself; the caller remains
responsible for `await connection.connect()` (and, eventually,
`await connection.close()`).

## Config keys (`ProviderConfig.options` for `provider="rabbitmq"`)

These keys are **byte-identical, key for key, to the Go adapter's**
`bus/rabbitmq/register.go` -- the same parsed JSON/YAML config document can
be handed to either language's factory unchanged. Documented once, here,
for both languages:

| Key                  | Type                | Required | Description |
|-----------------------|--------------------|----------|--------------|
| `url`                 | string             | yes      | AMQP connection URL, e.g. `"amqp://guest:guest@localhost:5672/"`. |
| `retry_ttls_ms`       | list of number (ms) | no      | An ORDERED list of per-stage TTLs, one per tiered-retry stage (index 0 = stage 1's TTL, etc.) -- see "Semantics" below. **Both the number of stages and each stage's TTL are entirely up to the calling application** -- there is no fixed stage count baked into this library; supply as many or as few entries as you want your retry escalation to have. Absent or empty falls back to the adapter's built-in default of three stages, `[300_000, 3_600_000, 21_600_000]` (5m -> 1h -> 6h) -- an example default, not a requirement. `len(retry_ttls_ms)` is this source's number of configured retry stages, and MUST equal the `max_retries` a `Consumer.consume` call for that source is given. |
| `reconnect_delay_ms`  | number (ms)        | no       | Backoff between automatic reconnect attempts after the connection drops. Absent or non-positive uses the adapter's default (2s). |
| `prefetch`            | number             | no       | Consumer QoS prefetch count. Absent or non-positive uses the adapter's default (16). |

Keys are lowercase snake_case; unrecognized keys are ignored (so one
shared config document may carry keys meant for other providers). See
`messagebus.rabbitmq.register`'s module docstring for the full
option-parsing contract.

## Registering the RabbitMQ provider

Unlike the Go adapter (which self-registers via an `init()` function --
merely blank-importing `bus/rabbitmq` is enough), this package requires an
**explicit** `messagebus.rabbitmq.register()` call before
`create_message_bus` can resolve `provider="rabbitmq"`. This is
deliberate: `messagebus.rabbitmq`'s package `__init__` already does
non-trivial work on import (eagerly importing every `aio-pika`-backed
submodule so its direct-construction API is available), and silently also
mutating `messagebus.factory`'s shared, process-wide registry as a side
effect of that same import would be a surprising, hard-to-audit behavior.
So:

```python
import messagebus.rabbitmq

messagebus.rabbitmq.register()  # wires "rabbitmq" into messagebus.factory
```

Call it once, at your composition root, before your first
`create_message_bus(...)` call. Tests that want isolation from other
tests' registrations should construct their own
`messagebus.factory.Registry()` and pass it to
`messagebus.rabbitmq.register(registry=...)` instead of touching the
shared default registry.

If the `rabbitmq` extra isn't installed, importing `messagebus.rabbitmq`
(and therefore this whole registration step) raises
`messagebus.rabbitmq.RabbitMQExtraNotInstalledError` -- a typed,
actionable `ImportError` subclass telling you to
`pip install "messagebus[rabbitmq]"` -- rather than a bare
`ModuleNotFoundError` from deep inside some submodule.

## Request/response RPC (`messagebus.rpc`)

On top of `messagebus.typed`/`messagebus.publisher`, this package offers a
generic, provider-agnostic RPC layer: a typed caller-side `call`, and a
responder-side `register_rpc_handler` that auto-translates a raised
handler exception into a structured error reply. Neither side ever
hand-builds an `ErrorResponse` protobuf message or manually branches on
"was this an error" -- that detection is entirely automatic, based on the
reply's `Any` payload type.

```python
import asyncio

from google.protobuf import wrappers_pb2

from messagebus.rpc import RPCError, call, register_rpc_handler
from messagebus.typed import Registry


# --- responder side ---
registry = Registry()


async def double(req: wrappers_pb2.Int32Value) -> wrappers_pb2.Int32Value:
    return wrappers_pb2.Int32Value(value=req.value * 2)


register_rpc_handler(registry, wrappers_pb2.Int32Value, double, publisher)
# consumer.consume(["math.double"], registry) as usual, elsewhere.


# --- caller side ---
async def main() -> None:
    async with asyncio.timeout(5):  # caller owns the timeout entirely
        try:
            resp = await call(
                publisher,
                "math.double",
                wrappers_pb2.Int32Value(value=21),
                wrappers_pb2.Int32Value,
            )
        except RPCError as exc:
            # exc.error_response is the responder's ErrorResponse, verbatim
            print("rpc failed:", exc.error_response.code, exc.error_response.message)
        else:
            print("result:", resp.value)
```

Key points:

- **`call[ReqT, RespT](publisher, destination, req, response_class) -> RespT`**
  publishes `req` as a fresh envelope with a `reply_to`/`correlation_id`
  pair, awaits the correlated reply, and unpacks it into `response_class`.
  Unlike Go's `Call[TReq, TResp](ctx, pub, dest, req) (TResp, error)` --
  which infers `TResp` purely from the call site's own generic
  instantiation -- Python's `call` takes an explicit `response_class:
  type[RespT]` argument, since Python (unlike Go) has no way to construct
  or unpack into a bare type parameter without a runtime value to name it.
- **No library-owned timeout.** `call` accepts no timeout parameter and
  applies no default: bound it entirely with your own
  `async with asyncio.timeout(...):` (Go's equivalent is a `context.Context`
  deadline). If the reply never arrives before that fires, `call` converts
  the resulting `asyncio.CancelledError` into `messagebus.rpc.
  RPCTimeoutError`, carrying `failure_reason == "rpc_timeout"`, rather than
  letting a bare `CancelledError`/`TimeoutError` escape.
- **`register_rpc_handler(registry, message_class, handler, publisher)`**
  registers a responder-side handler that receives a concrete `ReqT` and
  returns (or raises) a concrete `RespT`; a raised exception is
  auto-translated into an `ErrorResponse` reply. Raise
  `messagebus.rpc.RPCHandlerError(code, message, details="")` to control
  the reply's `code`/`details` precisely; any other exception type falls
  back to `code = type(exc).__name__` (Go's equivalent fallback is
  `reflect.TypeOf(err).String()`) -- app code is never required to import
  or raise `RPCHandlerError` to get a correct error reply.
- **`as_rpc_error(exc) -> ErrorResponse | None`** recovers a caught
  exception's `ErrorResponse`, walking `__cause__`/`__context__` (mirrors
  `messagebus.factory.is_unknown_provider`'s shape), for callers that want
  to branch on `code` without a bare `except RPCError`.
- If a reply's publish itself fails, the responder's generated adapter
  raises `ReplyUndeliverableError` -- an ordinary, non-terminal exception
  (`failure_reason = "reply_undeliverable"`) that escalates through the
  same retry/dead-letter-stage machinery as any other transient handler
  failure, never a poison outcome.

See `src/messagebus/rpc.py`'s module docstring for the full contract
(reply-queue-per-connection scheme, correlation, abandoned-call cleanup).

## Semantics: ack / nack / reject / retry / dead-letter

This package mirrors the Go core's ack/nack/reject/retry/dead-letter
contract exactly -- same outcomes, same retry-budget semantics, same
`failure_reason` vocabulary. The full, normative contract lives in the
[`Consumer`/`Handler` module docstring](src/messagebus/consumer.py) and in
[`docs/envelope.md`](docs/envelope.md); in summary:

- **Three outcomes** per `Handler` invocation: **ack** (processed
  successfully, permanently removed), **reject** / nack-without-requeue
  (a dead-letter event: either a transient failure that starts another
  retry cycle, or a terminal failure that lands in the parking/dead-letter
  destination), and **nack-with-requeue** (infra-level interruption --
  never a business-logic outcome).
- **Message-type dispatch, and the `unregistered_message_type` poison
  case.** `Consumer.consume` dispatches each decoded message to whichever
  handler `registry.handler_for(message.message_type)` returns. A
  `message_type` with no registered handler is a bounded terminal poison
  outcome (`failure_reason = "unregistered_message_type"`) -- rejected
  immediately via the same `max_retries`/dead-letter machinery, never an
  unbounded native requeue, and the handler is never invoked.
- **Tiered, escalating retry -- not a single fixed delay, and not a fixed
  stage count.** Each source has `N` ordered retry stages, each with its
  own, longer TTL. **`N` and every stage's TTL are configured by the
  calling application** (`Config.retry_ttls` / the `retry_ttls_ms` factory
  option, above) -- the adapter ships only a built-in *default* of three
  stages (5m -> 1h -> 6h) for callers that don't need to tune it; there is
  nothing library-fixed about "three stages" or those particular
  durations. A transient handler failure escalates the message to its
  *next* stage's retry queue; that stage's native TTL expiry bounces it
  back onto the main queue for redelivery; a failure at the *final*
  configured stage rejects it straight to the terminal parking
  destination instead of escalating further. `max_retries` MUST equal the
  number of configured stages. `dead_letter.retry_stage`/
  `dead_letter.max_retry_stages` (in addition to the existing
  `retry_count`) let a consumer read which tier a message is in directly,
  without reconstructing it from `retry_count` and out-of-band
  configuration.
- **Native DLX, not an app-level retry loop.** The RabbitMQ adapter never
  hand-maintains a retry counter: every non-ack outcome is a single,
  adapter-driven publish to the correct next destination (retry-stage
  queue or parking queue), followed by an ack of the original delivery --
  never a plain nack relying on a queue's own static dead-letter
  arguments, because a tiered topology's escalation target depends on the
  message's own retry count, which a queue's declare-time arguments cannot
  express. The adapter only ever reads `x-death` back on redelivery and
  translates it into the provider-agnostic `dead_letter` field -- it never
  increments anything itself.
- **Interruption is not a business-logic failure.** If the consumer is
  shutting down and the handler's task is cancelled
  (`asyncio.CancelledError`) before it returns or raises, the delivery is
  left unacknowledged for RabbitMQ's own unacked-redelivery mechanics: no
  dead-letter event is recorded, and `retry_count` is left untouched.
- **`max_retries_exceeded`** is the one terminal, bus-assigned
  `failure_reason` an ordinary `Handler` exception can produce: once a
  message's `dead_letter.retry_count` has reached the `max_retries` passed
  to `Consumer.consume`, the consumer skips invoking the `Handler`
  entirely and rejects straight to the terminal parking/dead-letter
  destination.
- **`payload_decode_error`** is a separate poison case from
  `unregistered_message_type`: the envelope's `message_type` matched a
  registered handler, but unpacking its `payload` `Any` into that
  handler's concrete message class failed (a schema mismatch, or a
  corrupt/absent payload). Raised as `PoisonMessageError` by the typed
  dispatch layer; the handler is never invoked.
- **`rpc_timeout`/`reply_undeliverable`** are RPC-specific, and
  deliberately **not terminal**: they are ordinary, in-flight retry-cycle
  hop reasons (a caller's watchdog gave up waiting for a reply; a
  produced reply couldn't be published) that escalate exactly like any
  other transient handler failure -- never bus-assigned poison outcomes.

A Go caller and a Python caller of equivalent adapters are guaranteed to
observe identical behavior under this contract; only the
language-idiomatic syntax for signalling a handler's outcome differs (Go:
return an `error`; Python: raise an exception, or return normally for
success).

## Publish-time auto-declare

Both the RabbitMQ `Publisher` and `Consumer` auto-declare a source's full
topology (main queue, every tiered retry-stage queue, and the parking
queue, plus their bindings) the first time they touch that source --
`Consumer.consume` on first `consume()`, and, as of this cycle,
`Publisher.publish` on the *first publish to that destination* too. This
closes the cross-language "publish raced ahead of any consumer" gotcha:
previously, a message published to a routing key/source before any
consumer had declared and bound that source's queue topology was silently
dropped by `MAIN_EXCHANGE` (a topic exchange discards unroutable
messages). With publish-time auto-declare, `publish("orders.created",
...)` establishes that destination's topology itself if nothing has, so a
consumer started later still receives it.

Two callers publishing/consuming the same source must still agree on
`retry_ttls`/`retry_ttls_ms` (both its values *and* its length) if either
one might be the first to declare that source's topology -- AMQP queue
(re)declaration fails with a 406 `PRECONDITION_FAILED` channel error if a
later declare's arguments don't match byte-for-byte. If you need to
guarantee topology exists before either a publish or a consume happens
(e.g. to pre-warm a broker at deploy time), call
`messagebus.rabbitmq.topology.declare_source_topology` directly, once, at
startup.

## Development

```bash
uv sync --extra dev   # or: pip install -e ".[dev]"
pytest
ruff check .
mypy --strict src tests
```
