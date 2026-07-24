"""RabbitMQ wire topology constants and naming conventions -- TIERED RETRY
(cycle 2 / PY-RABBIT-REBUILD).

This file is the Python mirror of the Go adapter's ``bus/rabbitmq/topology.go``
and ``bus/rabbitmq/doc.go``. Every value here MUST be treated as normative
and MUST be reproduced byte-for-byte (including argument names/types/units)
so that a Go publisher/consumer and a Python publisher/consumer can
interoperate against the same broker. This module (plus
``messagebus.rabbitmq.deadletter`` and ``messagebus.rabbitmq.consumer``) is
the AUTHORITATIVE topology spec the Go adapter's GO-RABBIT-REBUILD mirrors.

--------------------------------------------------------------------------
Cycle-2 rebuild: tiered, escalating-TTL retry (replaces cycle-1's single
fixed-TTL retry queue)
--------------------------------------------------------------------------

Cycle 1 gave every source exactly one retry queue with one fixed TTL. Cycle
2 replaces that with ``N`` ORDERED retry-STAGE queues per source, each with
its own, escalating TTL (``Config.retry_ttls``, e.g. 5m -> 1h -> 6h): a
message that fails is held for stage 1's (short) TTL, then -- if it fails
again -- stage 2's (longer) TTL, and so on, up to the final configured
stage, after which it is terminally parked rather than retried again.
``max_retries`` (the budget a ``Consumer.consume`` call is configured with,
per ``messagebus.consumer`` Section 4) MUST equal ``N`` (``len(Config.
retry_ttls)``) for this topology to behave correctly end to end -- see
``messagebus.rabbitmq.consumer``'s module docstring for what happens
defensively if a caller lets the two diverge.

# Four moving parts per logical source/destination (was three in cycle 1)

A single caller-chosen name -- ``destination`` in
``messagebus.publisher.Publisher.publish`` and ``queue``/``source`` in
``messagebus.consumer.Consumer.consume`` -- drives the declaration of
``2 + N`` RabbitMQ queues and their bindings, where ``N`` is the number of
configured retry stages. Given ``source = "orders.created"`` and
``N = 3`` (the default, ``DEFAULT_RETRY_STAGE_TTLS``) as a worked example:

1. The MAIN queue, named exactly ``"orders.created"`` (the source string,
   verbatim, no prefix/suffix). This is the only queue a ``Handler`` ever
   actually receives deliveries from.
2. N RETRY-STAGE queues, named ``"orders.created.retry.1"``,
   ``"orders.created.retry.2"``, ``"orders.created.retry.3"``
   (``retry_stage_queue_name(source, stage)`` for ``stage`` in ``1..N``,
   1-indexed -- matching ``DeadLetter.retry_stage``'s own 1-indexed
   convention in ``envelope.proto``).
3. The PARKING queue, named ``"orders.created.parking"``
   (``source + PARKING_QUEUE_SUFFIX``, unchanged from cycle 1). This is the
   terminal dead-letter destination: operators inspect/replay it
   out-of-band; this adapter's own ``Consumer`` never subscribes to it.

# The two fixed exchanges (unchanged from cycle 1)

* ``MAIN_EXCHANGE = "bus.topic"``, type ``"topic"``, durable, not
  auto-deleted. Every ``publish`` call publishes here, using the
  caller-supplied destination string verbatim as the routing key. Every main
  queue is bound here with its own name as the exact-match binding key.
* ``DLX_EXCHANGE = "bus.dlx"``, type ``"topic"``, durable, not auto-deleted.
  Used for retry-stage routing (escalation AND bounce-back), and for
  terminal/parking routing, distinguished purely by routing key.

Both exchanges are declared once, unconditionally, every time the connection
adapter connects (including after an automatic reconnect) -- see
``messagebus.rabbitmq.connection``. Declaration is idempotent because the
arguments never vary.

--------------------------------------------------------------------------
Per-source queue declaration and arguments
--------------------------------------------------------------------------

Declared idempotently in two places (item 7 of the PY-RABBIT-REBUILD brief,
the "publish-auto-declare race fix"):

1. By ``Consumer.consume``, once per source, before it starts consuming
   (unchanged mechanism from cycle 1 -- see ``messagebus.rabbitmq.consumer``).
2. By ``Publisher.publish``, the FIRST time it publishes to a given
   destination (new in cycle 2 -- see ``messagebus.rabbitmq.publisher``).
   Without this, a publish that races ahead of any consumer's own
   ``consume`` call for that destination has nowhere durable to be routed
   (``MAIN_EXCHANGE`` silently drops a message published under a routing
   key no queue is yet bound to) -- this closes that race.

Both call ``declare_source_topology`` below, which is idempotent (AMQP
queue/exchange/binding declaration is idempotent as long as arguments never
change across calls, which they never do here) and also exported publicly
(``messagebus.rabbitmq.declare_source_topology``) for a caller -- e.g. the
X-RT harness -- to pre-declare a source's full topology up front (parity
with cycle 1's ``DeclareSourceTopology`` helper on the Go side).

    MAIN queue "orders.created" arguments: NONE.

    Cycle-1 note: cycle 1's main queue carried static
    ``x-dead-letter-exchange``/``x-dead-letter-routing-key`` arguments, so a
    plain ``nack(requeue=False)`` off the main queue was enough for
    RabbitMQ's own native dead-lettering to route a failed delivery into
    (the one) retry queue, with zero application code involved in the
    routing decision. Tiered retry breaks this: a queue's dead-letter
    arguments are fixed at declare time and cannot vary per message, so a
    single, static main-queue argument can only ever route to ONE retry
    stage, never to "whichever stage this message's retry_count says it
    should escalate to next." There is no purely-declarative way to make a
    reject's destination depend on how many times this exact message has
    already failed. Consequently, in cycle 2, the main queue carries NO
    dead-letter arguments at all, and ``messagebus.rabbitmq.consumer`` NEVER
    calls ``nack``/``reject`` on a main-queue delivery for any outcome:
    every non-ack outcome (retry-escalation AND terminal-parking alike) is
    instead a single, immediate, adapter-driven manual publish to the
    correct destination queue, followed by an ack of the original delivery
    (publish-then-ack, exactly the pattern cycle 1 already used ONLY for
    its terminal/parking outcome -- cycle 2 generalizes that same pattern to
    every outcome). This is a one-shot routing DECISION, not a retry LOOP:
    there is no sleep, no polling, and no application-level re-delivery
    timer anywhere in this package -- the actual backoff/wait is still 100%
    native, provided entirely by each retry-stage queue's own
    ``x-message-ttl`` below. See ``messagebus.rabbitmq.consumer`` for the
    exact decision procedure.

    RETRY-STAGE queue "orders.created.retry.<stage>" arguments (for
    ``stage`` in ``1..N``):
      x-dead-letter-exchange:    "bus.topic"               (MAIN_EXCHANGE)
      x-dead-letter-routing-key: "orders.created"          (source, verbatim
                                 -- identical for EVERY stage: every stage
                                 bounces back to the SAME main queue when its
                                 own TTL expires. This one hop -- retry-stage
                                 TTL expiry back onto MAIN_EXCHANGE -- is
                                 pure native RabbitMQ dead-lettering, zero
                                 adapter code involved, exactly like cycle
                                 1's single retry queue.)
      x-message-ttl:             Config.retry_ttls[stage-1], in whole
                                 milliseconds (e.g. stage 1 -> 300000 (5m),
                                 stage 2 -> 3600000 (1h), stage 3 ->
                                 21600000 (6h), for the 3-stage default
                                 ``DEFAULT_RETRY_STAGE_TTLS``).
    RETRY-STAGE queue binding: exchange "bus.dlx", routing key
      "orders.created.retry.<stage>" (``retry_stage_routing_key(source,
      stage)``, always identical to the queue's own name -- this package
      deliberately never distinguishes "queue name" from "binding key"
      anywhere, to keep the topology unambiguous for a second-language
      implementer).

    PARKING queue "orders.created.parking" arguments: none (unchanged from
    cycle 1).
    PARKING queue binding: exchange "bus.dlx", routing key
      "orders.created.parking" (unchanged from cycle 1).

--------------------------------------------------------------------------
Stage escalation, in one sentence
--------------------------------------------------------------------------

On an ordinary (non-poison, under-budget) handler failure, the adapter
computes ``next_stage = current_retry_count + 1`` (1-indexed; see
``messagebus.rabbitmq.deadletter`` for exactly how ``current_retry_count``
is derived from the incoming delivery's native ``x-death`` header) and
manually publishes the ORIGINAL delivery's bytes/headers, UNCHANGED, to
``DLX_EXCHANGE`` under ``retry_stage_routing_key(source, next_stage)``, then
acks the original delivery off the main queue. From that point on,
everything is native again: the target stage queue holds the message for
its own TTL, then RabbitMQ's own dead-lettering bounces it back onto
``MAIN_EXCHANGE`` (routing key = ``source``) for redelivery, appending a
fresh, genuinely native ``x-death`` entry (``reason: "expired"``, ``queue:
"orders.created.retry.<next_stage>"``) that the NEXT delivery's stage
computation reads. See ``messagebus.rabbitmq.deadletter`` and
``messagebus.rabbitmq.consumer`` for the full, precise algorithm and code.

See ``docs/envelope.md`` Section 7.2 (superseded prose companion; the
authoritative spec is this module's docstring plus
``messagebus.rabbitmq.deadletter``/``messagebus.rabbitmq.consumer``) for
background on the provider-agnostic ``dead_letter`` shape this topology
populates.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import timedelta
from typing import Any, Final

from aio_pika import ExchangeType
from aio_pika.abc import AbstractChannel, AbstractQueue

# MAIN_EXCHANGE is the single fixed topic exchange every application message
# is published to, regardless of destination/source name. Not configurable:
# every language binding of this bus hardcodes this exact name so
# producers/consumers written in different languages/processes still
# address the same exchange.
MAIN_EXCHANGE: Final[str] = "bus.topic"

# MAIN_EXCHANGE_TYPE is MAIN_EXCHANGE's declared type.
MAIN_EXCHANGE_TYPE: Final[ExchangeType] = ExchangeType.TOPIC

# DLX_EXCHANGE is the single fixed topic exchange used for retry-stage
# escalation routing, native bounce-back routing, AND terminal/parking
# routing. Not configurable, for the same reason as MAIN_EXCHANGE.
DLX_EXCHANGE: Final[str] = "bus.dlx"

# DLX_EXCHANGE_TYPE is DLX_EXCHANGE's declared type.
DLX_EXCHANGE_TYPE: Final[ExchangeType] = ExchangeType.TOPIC

# RETRY_QUEUE_SUFFIX, together with a 1-indexed stage number, names each
# per-source retry-STAGE queue: source "orders.created" stage 1 ->
# "orders.created.retry.1" (see ``retry_stage_queue_name``). Fixed, not
# configurable.
RETRY_QUEUE_SUFFIX: Final[str] = ".retry"

# PARKING_QUEUE_SUFFIX names the per-source terminal dead-letter ("parking")
# queue, appended to the source/destination name (e.g. source
# "orders.created" -> parking queue "orders.created.parking"). Fixed, not
# configurable. Unchanged from cycle 1.
PARKING_QUEUE_SUFFIX: Final[str] = ".parking"

# DEFAULT_RETRY_STAGE_TTLS is the default ORDERED list of escalating
# retry-stage TTLs used when ``Config.retry_ttls`` is unset (or empty).
# len(DEFAULT_RETRY_STAGE_TTLS) is the default number of tiered-retry
# stages (``N``) -- 3 -- and therefore the default ``max_retry_stages`` a
# ``Consumer.consume`` call's ``max_retries`` MUST match. Every language
# binding defaults to these exact values (mirrors the Go adapter's
# ``DefaultRetryStageTTLs = []time.Duration{5 * time.Minute, time.Hour, 6 *
# time.Hour}``). An operator MAY override the whole list via
# ``Config.retry_ttls``, but doing so on only one side of a cross-language
# deployment sharing a broker produces a divergent (though still
# functionally correct) retry cadence -- and, more importantly, the length
# of the list (the number of stages) MUST agree across every process that
# might declare a given source's topology first, or queue (re)declaration
# fails with a 406 PRECONDITION_FAILED channel error (an existing-queue's
# ``x-message-ttl`` argument cannot be silently redeclared to a different
# value).
DEFAULT_RETRY_STAGE_TTLS: Final[tuple[timedelta, ...]] = (
    timedelta(minutes=5),
    timedelta(hours=1),
    timedelta(hours=6),
)

# HEADER_FAILURE_REASON is a custom (non-envelope, transport-only) AMQP
# message header this adapter sets on a message it parks directly onto the
# terminal/parking destination when the message's body could not be decoded
# as a valid envelope at all (failure_reason "decode_error") and therefore no
# valid envelope-shaped dead_letter JSON object could be embedded in the
# body. See messagebus.rabbitmq.consumer for why this one case is handled
# differently from every other terminal reason. Unchanged from cycle 1.
HEADER_FAILURE_REASON: Final[str] = "x-bus-failure-reason"

# X_DEATH_HEADER is the AMQP header RabbitMQ itself populates on any message
# that has passed through at least one native dead-lettering event. It is
# read-only from this adapter's point of view; the adapter only ever reads
# it (see messagebus.rabbitmq.deadletter), never writes it directly.
X_DEATH_HEADER: Final[str] = "x-death"


def retry_stage_queue_name(source: str, stage: int) -> str:
    """Return the fixed name of the 1-indexed ``stage``'s retry queue for
    ``source`` (e.g. ``retry_stage_queue_name("orders.created", 2) ==
    "orders.created.retry.2"``).

    ``stage`` MUST be a positive integer (``>= 1``); this is never validated
    at runtime here (every caller in this package derives ``stage`` from
    trusted, already-bounds-checked values), mirroring the Go side's
    equivalent naming function.
    """
    return f"{source}{RETRY_QUEUE_SUFFIX}.{stage}"


def retry_stage_routing_key(source: str, stage: int) -> str:
    """Return the ``DLX_EXCHANGE`` routing key used to route a message into
    ``stage``'s retry queue for ``source``.

    Always identical to ``retry_stage_queue_name(source, stage)`` -- this
    package deliberately never distinguishes "queue name" from "binding
    key" anywhere, to keep the topology unambiguous for a second-language
    implementer.
    """
    return retry_stage_queue_name(source, stage)


def parse_retry_stage(queue: str, source: str) -> int | None:
    """Parse the 1-indexed stage number out of ``queue`` if (and only if)
    ``queue`` is exactly one of ``source``'s own retry-stage queue names
    (i.e. ``queue == retry_stage_queue_name(source, stage)`` for some
    positive integer ``stage``). Returns ``None`` for any other queue name
    (a different source's retry queue, this source's main/parking queue, or
    a queue from an unrelated/non-conformant topology entirely).

    This is the single place that turns a raw ``x-death`` entry's ``queue``
    field back into "which tiered-retry stage did this hop come from" -- see
    ``messagebus.rabbitmq.deadletter.dead_letter_from_x_death``, the only
    caller.
    """
    prefix = f"{source}{RETRY_QUEUE_SUFFIX}."
    if not queue.startswith(prefix):
        return None
    suffix = queue[len(prefix) :]
    if not suffix.isdigit():
        return None
    stage = int(suffix)
    return stage if stage >= 1 else None


def parking_queue_name(source: str) -> str:
    """Return the fixed name of the terminal/parking queue for ``source``.
    Unchanged from cycle 1."""
    return source + PARKING_QUEUE_SUFFIX


def parking_routing_key(source: str) -> str:
    """Return the DLX_EXCHANGE routing key used to route a
    terminally-rejected message into its parking queue.

    Always identical to ``parking_queue_name(source)``. Unchanged from
    cycle 1.
    """
    return parking_queue_name(source)


async def declare_fixed_topology(channel: AbstractChannel) -> None:
    """Idempotently declare the two fixed exchanges (MAIN_EXCHANGE,
    DLX_EXCHANGE) that exist regardless of any particular source/destination
    name.

    Safe to call on every connect (including every reconnect) and from any
    channel: AMQP exchange declaration is idempotent as long as the
    arguments never change across calls, which they never do here (fixed
    constants). Unchanged from cycle 1.
    """
    await channel.declare_exchange(MAIN_EXCHANGE, MAIN_EXCHANGE_TYPE, durable=True)
    await channel.declare_exchange(DLX_EXCHANGE, DLX_EXCHANGE_TYPE, durable=True)


async def declare_source_topology(
    channel: AbstractChannel, source: str, retry_ttls: Sequence[timedelta]
) -> tuple[AbstractQueue, tuple[AbstractQueue, ...], AbstractQueue]:
    """Idempotently declare and bind every queue that belongs to one
    source/destination name under the tiered-retry topology: the main
    queue itself, its ``len(retry_ttls)`` ordered retry-stage queues, and
    its parking queue.

    See this module's docstring for the full specification of every
    argument below; nothing here may change without updating that docstring
    (and its Go equivalent) in lockstep.

    Exported as public API (also available as
    ``messagebus.rabbitmq.declare_source_topology``) for two reasons (item
    7/8 of the PY-RABBIT-REBUILD brief):

    1. So a caller -- e.g. the X-RT harness -- can pre-declare a source's
       topology up front, on a channel/connection it manages itself, parity
       with cycle 1's ``DeclareSourceTopology`` helper.
    2. Because it is now called from TWO places in this adapter, not one:
       ``Consumer.consume`` (unchanged from cycle 1: once per source,
       before it starts consuming) AND ``Publisher.publish`` (new in cycle
       2: the first time it publishes to a given destination, closing the
       "publish races ahead of any consumer's declare" gap -- see
       ``messagebus.rabbitmq.publisher``).

    Calling this function more than once for the same ``(source,
    retry_ttls)`` pair -- from either call site, on any channel, including
    implicitly again on every reconnect via aio-pika's "robust"
    declare/bind replay -- is harmless: AMQP queue/exchange/binding
    declaration is idempotent as long as the arguments never change across
    calls. ``retry_ttls`` (both its values AND its length) is exactly such
    an argument: every process that might declare a given source's topology
    first MUST agree on the same ordered list, or (re)declaration fails
    with a 406 PRECONDITION_FAILED channel error -- see
    ``messagebus.rabbitmq.config.Config.retry_ttls``.

    Returns ``(main_queue, retry_stage_queues, parking_queue)``, where
    ``retry_stage_queues`` is an ``N``-tuple ordered by ascending stage
    number (index 0 == stage 1).
    """
    main_queue = await channel.declare_queue(source, durable=True, arguments=None)
    await main_queue.bind(MAIN_EXCHANGE, source)

    retry_queues: list[AbstractQueue] = []
    for index, ttl in enumerate(retry_ttls):
        stage = index + 1
        stage_key = retry_stage_routing_key(source, stage)
        stage_args: dict[str, Any] = {
            "x-dead-letter-exchange": MAIN_EXCHANGE,
            "x-dead-letter-routing-key": source,
            "x-message-ttl": int(ttl / timedelta(milliseconds=1)),
        }
        stage_queue = await channel.declare_queue(
            retry_stage_queue_name(source, stage), durable=True, arguments=stage_args
        )
        await stage_queue.bind(DLX_EXCHANGE, stage_key)
        retry_queues.append(stage_queue)

    parking_queue_obj = await channel.declare_queue(parking_queue_name(source), durable=True)
    await parking_queue_obj.bind(DLX_EXCHANGE, parking_routing_key(source))

    return main_queue, tuple(retry_queues), parking_queue_obj
