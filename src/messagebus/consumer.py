"""Consumer abstraction and the core retry/ack/error semantics contract.

This module is the single source of truth for how this bus handles
message-processing outcomes: acknowledgement, negative acknowledgement,
rejection, redelivery, retry budgets, poison messages, and dead-letter
surfacing. It is deliberately provider-agnostic: it defines *observable*
behavior only, in terms of the abstract ``dead_letter`` metadata carried by
the ``messagebus.envelope.v1.Envelope`` wire contract (see
``messagebus.message.DeadLetter`` and that proto's own doc comments /
``DESIGN.md``), never in terms of any one broker's native mechanism (e.g.
RabbitMQ's ``x-death``/DLX -- that translation is the RabbitMQ adapter's
job).

A Go caller and a Python caller of equivalent adapters MUST observe
identical behavior under this contract; only the language-idiomatic
*syntax* for signalling a handler's outcome differs (Go: a handler returns
an ``error``; Python: a handler raises an exception, or returns normally
for success). This module is the one place in this codebase permitted to
define that mapping, and it is written to be diffed directly against the
equivalent Go doc comments for consistency.

--------------------------------------------------------------------------
0. Cycle-2 registry-driven, multi-queue consume (vs. cycle-1)
--------------------------------------------------------------------------

Cycle 1's ``Consumer.consume`` took a single ``queue: str`` and a single
``Handler``, invoked unconditionally for every decoded message on that one
queue. Cycle 2 replaces that with ``consume(sources, registry, ...)``:

* ``sources`` is a sequence of provider-agnostic source names (queues/
  topics/subjects) to consume from concurrently, in one call, rather than
  requiring the caller to make one ``consume`` call per source.
* ``registry`` is a ``messagebus.registry.HandlerRegistry``: rather than one
  fixed ``Handler`` for everything a source produces, each decoded
  ``Message`` is dispatched to whichever ``Handler`` is registered for its
  ``message_type`` (see ``messagebus.registry``'s module docstring for
  exactly how much of that dispatch this task builds vs. defers to
  PY-REGISTRY). A ``message_type`` with no registered handler is a new
  poison case -- see Section 3, ``FAILURE_REASON_UNREGISTERED_MESSAGE_TYPE``.

Everything else in this module's contract (ack/nack/reject, the retry
budget, dead-letter surfacing) is unchanged in meaning between cycle 1 and
cycle 2; only the shape of what selects a ``Handler`` for a given message
has changed.

--------------------------------------------------------------------------
1. Handler contract
--------------------------------------------------------------------------

``Handler`` (``messagebus.registry.Handler``) is a single-message callback:
``Callable[[Message], Awaitable[None]]``. Its outcome is signalled entirely
by how it returns:

* Returns normally (no exception raised) -- the message was processed
  successfully. The consumer MUST **ack** it: permanent, successful
  removal of the message from the source it was delivered from. An acked
  message is never redelivered.
* Raises ``messagebus.errors.PoisonMessageError`` -- the handler has
  determined the message can *never* succeed, no matter how many times
  it is retried (e.g. unpacking its ``payload`` into the type its
  ``message_type`` claims fails, or it references business data that no
  longer exists). The consumer MUST treat this identically to a poison
  message detected at decode/dispatch time (Section 3 below): skip the
  retry budget entirely and go straight to a terminal **reject**.
* Raises any other exception -- a transient, potentially-retryable
  failure (e.g. a downstream dependency timed out). The consumer applies
  the retry-budget logic in Section 4 below.

A ``Handler`` MUST NOT be invoked at all for a message that failed to
decode (Section 3, case 1) or whose ``message_type`` has no registered
handler (Section 3, case 2) -- both are handled by the consumer before any
handler ever sees the message -- nor for a message whose retry budget is
already exhausted (Section 4).

--------------------------------------------------------------------------
2. ack / nack / reject, defined
--------------------------------------------------------------------------

These three outcomes are the provider-agnostic vocabulary every adapter's
``Consumer`` implementation must map its broker's native acknowledgement
primitives onto:

* **ack** -- "I processed this successfully." The broker permanently
  removes the message from the source it was delivered from. Never
  redelivered again.
* **nack-with-requeue** -- "I failed, but retry me immediately, on this
  same source, without going through the dead-letter path." This does
  *not* produce a dead-letter event and does *not* touch a message's
  ``dead_letter`` metadata: no ``failure_reason`` is recorded and
  ``retry_count`` is left exactly as it was. This path is reserved for
  cases where the handler never ran to completion and therefore never
  produced a real success/failure outcome to record -- i.e. infra-level
  interruption, not business-logic failure. There are exactly two such
  cases:

  - Infrastructure-level failures detected before any handler-specific
    business logic ran (e.g. the consumer's own broker connection is
    mid-reconnect).
  - Cooperative cancellation and graceful shutdown mid-handler: the
    handler's task/coroutine is cancelled (e.g. ``asyncio.CancelledError``
    propagating out of the handler because the consumer is shutting down,
    or the surrounding task/context was cancelled) before it completed
    normally or raised an application-level exception. The message is
    simply requeued for redelivery, exactly as if it had never been
    dispatched: no dead-letter event, no ``retry_count`` increment, and
    the ``dead_letter`` object -- if any was already present on the
    incoming message -- is left completely untouched.

  Ordinary ``Handler`` exceptions never take this path, because a handler
  failure that the handler itself raised (as opposed to being cancelled
  out from under it) must always be recorded as a dead-letter event so the
  retry budget and dead-letter metadata stay accurate and
  provider-agnostic.
* **reject** (equivalently: nack-without-requeue) -- "I failed; route
  this through the dead-letter path." This IS a dead-letter event: it is
  the only outcome that creates or increments a message's ``dead_letter``
  metadata. Depending on the adapter's broker-native configuration, a
  rejected message may come back around to the same source for another
  delivery attempt (a "retry cycle") or land permanently in a terminal
  dead-letter destination for manual inspection -- from this core
  contract's point of view, both are "reject"; the distinction is
  encoded entirely in whether the retry budget (Section 4) has been
  exhausted, not in which broker primitive was used.

Every ordinary ``Handler`` exception (i.e. anything other than the
poison-message case) results in **reject**, never nack-with-requeue.

--------------------------------------------------------------------------
3. Poison messages and the failure_reason vocabulary
--------------------------------------------------------------------------

A poison message is one that cannot be, or must not be, retried, because
retrying cannot change the outcome. There are exactly three ways a message
becomes poison in cycle 2 (cycle 1 had two; see below):

1. **Decode-time poison**: ``messagebus.codec.decode`` raises
   ``EnvelopeDecodeError`` (malformed protobuf bytes, an unrecognized
   ``schema_version``, or an ``id`` that is missing or not a canonical
   UUID -- see that module's docstring). The bytes on the wire do not
   change between delivery attempts, so no amount of redelivery will ever
   let this message decode successfully. ``failure_reason``:
   ``FAILURE_REASON_DECODE_ERROR``.
2. **Dispatch-time poison (new in cycle 2)**: the message decoded fine, but
   its ``message_type`` has no ``Handler`` registered in the ``registry``
   passed to ``consume`` (``registry.handler_for(message_type) is None`` --
   see ``messagebus.registry``). No amount of redelivery changes which
   handlers are registered for *this* message, so it is poison the same
   way an unrecognized cycle-1 ``content_type`` was.
   ``failure_reason``: ``FAILURE_REASON_UNREGISTERED_MESSAGE_TYPE``.
3. **Handler-declared poison**: the ``Handler`` raises
   ``PoisonMessageError`` for a message that decoded and dispatched fine
   but which the application has determined is permanently unprocessable
   (e.g. unpacking ``payload`` into the type ``message_type`` claims
   failed -- ``FAILURE_REASON_PAYLOAD_DECODE_ERROR`` -- or any other
   handler-supplied reason).

In all cases the consumer MUST **reject** the message immediately,
bypassing the retry budget entirely -- i.e. even if the message's current
``dead_letter.retry_count`` is ``0`` or otherwise well under
``max_retries``, it goes straight to the terminal dead-letter destination,
not through another retry cycle. The dead-letter event's
``failure_reason`` MUST be a stable, machine-readable value describing
which case applied, drawn from the enumerated vocabulary below (mirroring
the Go side's vocabulary field-for-field):

* ``FAILURE_REASON_DECODE_ERROR`` (``"decode_error"``) -- case 1 above.
* ``FAILURE_REASON_UNREGISTERED_MESSAGE_TYPE``
  (``"unregistered_message_type"``) -- case 2 above. New in cycle 2;
  supersedes cycle 1's ``"unsupported_content_type"`` now that
  ``content_type`` no longer exists on the wire envelope (see
  ``envelope.proto``'s companion ``DESIGN.md`` Section 3, "Retirement of
  unsupported_content_type").
* ``FAILURE_REASON_PAYLOAD_DECODE_ERROR`` (``"payload_decode_error"``) --
  part of case 3 above: the envelope decoded fine and ``message_type`` was
  recognized, but unpacking ``payload`` (the ``Any``) into that registered
  concrete type failed. New in cycle 2 -- the other half of what cycle 1's
  single ``"unsupported_content_type"`` reason could not distinguish (see
  ``DESIGN.md`` Section 3).
* ``FAILURE_REASON_MAX_RETRIES_EXCEEDED`` (``"max_retries_exceeded"``) --
  Section 4's retry-budget-exhausted case, and the *sole* bus-assigned
  terminal ``failure_reason`` for a non-poison message. There is no other
  terminal reason an ordinary ``Handler`` exception can produce: per
  Section 4, every ordinary exception either starts another retry cycle
  (while under budget) or hits this exact pre-handler check (once over
  budget) -- it never terminates the message by any other path.
* Any other handler-supplied reason string, for case 3 above, when the
  application has a more specific poison condition to report -- supplied
  via the ``reason`` parameter of ``messagebus.errors.PoisonMessageError``
  (mirroring the Go side's ``bus.Reject(reason, err)``), not via the
  exception's free-text human-readable message.

These are the only *bus-assigned* terminal/poison reasons. They are
distinct from ``FAILURE_REASON_RPC_TIMEOUT`` (``"rpc_timeout"``) and
``FAILURE_REASON_REPLY_UNDELIVERABLE`` (``"reply_undeliverable"``) -- two
more cycle-2 vocabulary additions, meaningful now that ``reply_to``/
``correlation_id`` formalize RPC as a first-class envelope concept. Per
``DESIGN.md`` Section 3, both of these are deliberately **not** terminal:
they are broker/framework-assigned, in-flight retry-cycle hop reasons --
"the RPC framework's watchdog gave up waiting for a reply" and "a produced
reply could not be published to ``reply_to``," respectively -- that
escalate exactly like any other ordinary handler failure (Section 4), not
bus-assigned poison outcomes. They are listed here for completeness of the
full cycle-2 vocabulary this module's constants expose, alongside
provider-native, non-terminal hop reasons such as ``"rejected"``,
``"expired"``, and ``"maxlen"``, which are surfaced from the broker's own
dead-letter metadata (e.g. RabbitMQ's ``x-death``) on a message still
cycling *within* its retry budget, are never assigned by this consumer, and
MUST NOT be confused with a terminal outcome. Establishing the RPC
framework that actually assigns ``rpc_timeout``/``reply_undeliverable`` is
out of scope for this task (a later RPC task); those two constants exist
here now purely so the vocabulary is complete and stable from cycle 2
onward.

This lets downstream tooling distinguish bus-assigned terminal/poison
reasons from provider-native or RPC-framework-assigned, still-in-flight
hop reasons, and from ordinary retry exhaustion (Section 4).

--------------------------------------------------------------------------
4. Redelivery and the retry budget
--------------------------------------------------------------------------

This bus provides at-least-once delivery: a message may be delivered to a
``Handler`` more than once, and a correctly-behaving ``Handler`` MUST be
idempotent with respect to ``id`` (the wire contract guarantees ``id`` is
stable across redeliveries of the same logical message).

Every ``Consumer.consume`` call is configured with a ``max_retries`` value:
the maximum number of dead-letter events -- NOT delivery attempts -- a
message may go through before the consumer stops retrying it. Before
invoking the ``Handler``, the consumer MUST inspect the incoming message's
``dead_letter`` metadata, if present:

* If ``dead_letter`` is absent, or ``dead_letter.retry_count <
  max_retries``: invoke the ``Handler`` normally.

  - If it returns normally: **ack**.
  - If it raises ``PoisonMessageError``: terminal **reject** per
    Section 3, regardless of ``retry_count``.
  - If it raises any other exception: **reject**, which hands the
    message back to the provider's native dead-letter mechanism for
    another retry cycle. The resulting redelivery carries a
    ``dead_letter`` object whose ``retry_count`` has been incremented --
    but that increment is performed by the broker's own dead-lettering
    machinery (e.g. RabbitMQ's ``x-death`` header), not by this consumer.
    The consumer never hand-maintains or increments a private counter of
    its own; it only ever reads the ``retry_count`` the provider surfaces
    on the next delivery and compares it against ``max_retries``.

* If ``dead_letter.retry_count >= max_retries``: the consumer MUST NOT
  invoke the ``Handler`` at all. It immediately performs a terminal
  **reject** with ``failure_reason = FAILURE_REASON_MAX_RETRIES_EXCEEDED``,
  to the adapter's terminal dead-letter destination, and MUST ensure the
  message is not redelivered to this same source again.

This means ``retry_count`` in the dead-letter metadata is always both
(a) the number of dead-letter events the message has been through, and
(b) directly comparable to ``max_retries`` without the consumer needing
any other external state -- the metadata carried on the message itself,
as surfaced by the provider's native broker metadata, is the sole source
of truth for how many retries remain. The consumer's only job is to read
and check this incoming value; it is the adapter's job (never the
consumer's) to populate it from that native metadata on each redelivery.
That is what makes this contract provider-agnostic, and what lets an
adapter like the RabbitMQ adapter rely entirely on ``x-death`` without
risking a double-counted retry budget: any adapter, for any broker, can
implement it correctly as long as it can read and write the ``dead_letter``
field on redelivery from its broker's own retry/redelivery metadata.

See ``messagebus.message.DeadLetter``'s docstring for how ``retry_stage``/
``max_retry_stages`` extend this same idea to a *tiered* multi-stage retry
topology (N escalating retry queues per source); populating those two
fields from a live broker's native tiered-retry metadata is the RabbitMQ
adapter's job (PY-RABBIT-REBUILD), not this module's -- this module's own
retry-budget contract above is expressed purely in terms of
``retry_count``/``max_retries`` and does not itself require tiered retry to
be implemented by any given adapter.

--------------------------------------------------------------------------
5. Dead-letter surfacing
--------------------------------------------------------------------------

A message that has exhausted its retry budget (or was poison from the
start, Section 3) is not silently dropped: it lands in whatever terminal
destination the adapter's ``consume`` configuration designates (a
provider-native DLQ, a dead-letter topic, etc.), still wrapped in the same
envelope shape, with ``dead_letter`` populated describing its failure
history. Application code that wants to observe or reprocess
dead-lettered messages does so by running a ``Consumer`` against that
terminal destination like any other source -- there is no separate API for
"the dead letter queue" in this core package, because from the bus's point
of view a dead-letter destination is just another source whose messages
happen to carry populated ``dead_letter`` metadata.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol, runtime_checkable

from messagebus.registry import Handler, HandlerRegistry

# --------------------------------------------------------------------------
# failure_reason vocabulary (cycle-2) -- see Section 3 above.
# --------------------------------------------------------------------------

FAILURE_REASON_DECODE_ERROR = "decode_error"
"""Bus-assigned terminal (poison) reason: the envelope itself failed to
decode. See Section 3, case 1."""

FAILURE_REASON_UNREGISTERED_MESSAGE_TYPE = "unregistered_message_type"
"""Bus-assigned terminal (poison) reason, new in cycle 2: the envelope
decoded fine but its ``message_type`` has no registered handler. See
Section 3, case 2. Supersedes cycle 1's retired ``"unsupported_content_type"``."""

FAILURE_REASON_PAYLOAD_DECODE_ERROR = "payload_decode_error"
"""Bus-assigned terminal (poison) reason, new in cycle 2: ``message_type``
was recognized but unpacking ``payload`` into that type failed. See
Section 3, case 3."""

FAILURE_REASON_MAX_RETRIES_EXCEEDED = "max_retries_exceeded"
"""The sole bus-assigned terminal failure_reason for an otherwise-ordinary
(non-poison) message. See Section 4."""

FAILURE_REASON_RPC_TIMEOUT = "rpc_timeout"
"""Non-terminal, in-flight retry-cycle hop reason, new in cycle 2: an RPC
framework's watchdog gave up waiting for a reply. See Section 3."""

FAILURE_REASON_REPLY_UNDELIVERABLE = "reply_undeliverable"
"""Non-terminal, in-flight retry-cycle hop reason, new in cycle 2: an RPC
handler's reply could not be published to ``reply_to``. See Section 3."""


@runtime_checkable
class Consumer(Protocol):
    """Consumes messages from one or more sources/topics and drives them
    through a ``registry``-selected ``Handler``, applying the
    ack/nack/reject/retry contract documented in this module's docstring.

    Defined as a ``typing.Protocol`` (structural typing) rather than an
    ``abc.ABC``, mirroring how a Go type satisfies an interface implicitly.
    Any adapter satisfies this protocol simply by having a matching
    ``consume``/``close`` shape.
    """

    async def consume(
        self,
        sources: Sequence[str],
        registry: HandlerRegistry,
        *,
        max_retries: int = 5,
    ) -> None:
        """Start consuming every source in ``sources`` concurrently,
        dispatching each decoded message to whichever ``Handler``
        ``registry`` returns for its ``message_type`` (see
        ``messagebus.registry.HandlerRegistry.handler_for``).

        Runs until cancelled or until ``close`` is called. ``max_retries``
        is the retry budget described in Section 4 of this module's
        docstring; it MUST be enforced against a message's
        ``dead_letter.retry_count``, not against any adapter-local
        delivery counter. A ``message_type`` with no registered handler
        MUST be terminally rejected per Section 3, case 2, without ever
        invoking a handler.
        """
        ...

    async def close(self) -> None:
        """Stop consuming and release any resources. Idempotent."""
        ...


__all__ = [
    "FAILURE_REASON_DECODE_ERROR",
    "FAILURE_REASON_MAX_RETRIES_EXCEEDED",
    "FAILURE_REASON_PAYLOAD_DECODE_ERROR",
    "FAILURE_REASON_REPLY_UNDELIVERABLE",
    "FAILURE_REASON_RPC_TIMEOUT",
    "FAILURE_REASON_UNREGISTERED_MESSAGE_TYPE",
    "Consumer",
    "Handler",
    "HandlerRegistry",
]
