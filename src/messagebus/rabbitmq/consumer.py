"""RabbitMQ consumer adapter -- TIERED RETRY (cycle 2 / PY-RABBIT-REBUILD).

Implements ``messagebus.consumer.Consumer`` on top of a
``messagebus.rabbitmq.connection.RabbitMQConnection``. Its one job (SRP) is:
declare each source's queue topology, receive deliveries, decode them,
dispatch to a ``Handler`` selected by ``message_type`` from the
``messagebus.registry.HandlerRegistry`` passed to ``consume``, enforce the
retry-budget/poison rules from ``messagebus.consumer``, and translate the
outcome into the right AMQP action. It never dials or closes a connection
itself (that is ``RabbitMQConnection``'s job) and never encodes an outgoing
envelope for a fresh ``publish`` (that is ``RabbitMQPublisher``'s job) -- it
only ever re-encodes an already-decoded message when manually routing it to
the parking queue (see ``_terminal_reject_message``).

Mirrors the Go adapter's ``bus/rabbitmq/consumer.go``. Reconnection is
transparent courtesy of aio-pika's "robust" primitives (see
``messagebus.rabbitmq.connection``'s module docstring): once
``main_queue.consume`` has been called on a robust channel/queue, aio-pika
itself replays the declare/bind/consume calls after every automatic
reconnect, with no code in this module involved.

--------------------------------------------------------------------------
Cycle-2 rebuild: every non-ack outcome is now a manual publish, never a
native nack/reject
--------------------------------------------------------------------------

Cycle 1's ``NACK`` outcome (an ordinary, transient ``Handler`` exception)
was a plain ``delivery.nack(requeue=False)``: the main queue's static
``x-dead-letter-exchange``/``x-dead-letter-routing-key`` arguments did the
rest, natively. The tiered-retry topology
(``messagebus.rabbitmq.topology``) cannot express that: a queue's
dead-letter target is fixed at declare time, so it cannot conditionally
route "to whichever stage this message's current retry count says it
should escalate to next." The main queue therefore carries NO dead-letter
arguments at all in cycle 2, and this module NEVER calls
``nack``/``reject`` on a main-queue delivery for any outcome. Instead,
every non-ack outcome -- both "retry, but escalate to the next tiered
stage" (this cycle's new behavior) and "terminal, park it" (unchanged
mechanism from cycle 1, now also carrying the tiered-stage fields) -- is a
single, immediate, adapter-driven manual publish to the correct
destination queue, followed by an ack of the original delivery
(publish-then-ack). This is a one-shot routing DECISION per delivery, never
a loop: there is no sleep, no polling, and no application-level redelivery
timer anywhere in this module -- the actual backoff/wait is still 100%
native, provided entirely by each retry-stage queue's own
``x-message-ttl``, and the bounce-back from a retry-stage queue's TTL
expiry onto ``MAIN_EXCHANGE`` is still 100% native RabbitMQ
dead-lettering. See ``messagebus.rabbitmq.topology`` and
``messagebus.rabbitmq.deadletter`` for the full topology/mapping this
builds on.

``max_retries`` (the ``consume`` argument) MUST equal
``len(config.retry_ttls)`` (the number of tiered-retry stages this
consumer's ``Config`` declares) for the retry budget and the topology to
agree on exactly when a message is terminally exhausted. This module
defends against the two values diverging anyway: if a computed escalation
target stage would exceed the number of ACTUALLY DECLARED stages (i.e. the
topology has fewer stages than ``max_retries`` implies), the message is
terminally parked (``FAILURE_REASON_MAX_RETRIES_EXCEEDED``) rather than
published to a stage queue that was never declared.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any

import aio_pika
from aio_pika.abc import AbstractExchange, AbstractIncomingMessage

from messagebus import codec
from messagebus.errors import EnvelopeDecodeError
from messagebus.message import DeadLetter, Message
from messagebus.rabbitmq.config import Config
from messagebus.rabbitmq.connection import RabbitMQConnection
from messagebus.rabbitmq.deadletter import dead_letter_from_x_death
from messagebus.rabbitmq.decide import (
    FAILURE_REASON_DECODE_ERROR,
    FAILURE_REASON_MAX_RETRIES_EXCEEDED,
    FAILURE_REASON_UNREGISTERED_MESSAGE_TYPE,
    OutcomeKind,
    decide_post_handler,
    decide_pre_handler,
)
from messagebus.rabbitmq.topology import (
    DLX_EXCHANGE,
    DLX_EXCHANGE_TYPE,
    HEADER_FAILURE_REASON,
    declare_source_topology,
    parking_routing_key,
    retry_stage_routing_key,
)
from messagebus.registry import HandlerRegistry

# _FALLBACK_TERMINAL_FAILURE_REASON is substituted whenever a terminal
# reject's own ``reason`` argument is somehow empty/falsy (should never
# happen in practice -- every call site below passes a non-empty constant
# or ``messagebus.rabbitmq.decide.decide_post_handler``'s own already-
# defended ``reason``). Mirrors ``decide_post_handler``'s own
# "poison_message" fallback and ``messagebus.rabbitmq.deadletter``'s
# fallback of the same name; guarantees ``messagebus.codec.encode``'s
# cycle-2 dead_letter validation (empty failure_reason is a hard encode
# failure) is defense-in-depth only and never actually triggered by this
# adapter's own parking republish -- see
# ``messagebus.rabbitmq.deadletter``'s module docstring,
# "encode_dead_letter_deferral" section.
_FALLBACK_TERMINAL_FAILURE_REASON = "poison_message"


class RabbitMQConsumer:
    """Consumes every source in ``sources`` over a ``RabbitMQConnection``,
    dispatching each decoded message to a ``registry``-selected ``Handler``
    and applying the ack/escalate/terminal-reject/retry contract documented
    in ``messagebus.consumer`` and this module's docstring.

    Satisfies ``messagebus.consumer.Consumer`` structurally.
    """

    def __init__(self, connection: RabbitMQConnection, config: Config) -> None:
        self._connection = connection
        self._config = config.with_defaults()
        self._closed_event = asyncio.Event()

    async def consume(
        self,
        sources: Sequence[str],
        registry: HandlerRegistry,
        *,
        max_retries: int = 5,
    ) -> None:
        """Start consuming every source in ``sources`` concurrently,
        dispatching each decoded message to whichever ``Handler``
        ``registry`` returns for its ``message_type``.

        Runs until ``close`` is called (returns normally) or this call's own
        ``asyncio`` task is cancelled (propagates ``asyncio.CancelledError``).
        A failure consuming any one source propagates and cancels the
        others (``asyncio.gather`` without ``return_exceptions``), so a
        caller sees the first failure rather than a partial, silently
        degraded subscription set.

        ``max_retries`` SHOULD equal ``len(config.retry_ttls)`` -- see this
        module's docstring.
        """
        await asyncio.gather(
            *(self._consume_one(source, registry, max_retries) for source in sources)
        )

    async def close(self) -> None:
        """Stop consuming every source and release resources. Idempotent."""
        self._closed_event.set()

    # ------------------------------------------------------------------
    # Per-source subscription
    # ------------------------------------------------------------------

    async def _consume_one(
        self, source: str, registry: HandlerRegistry, max_retries: int
    ) -> None:
        channel = await self._connection.channel(publisher_confirms=True)
        try:
            retry_ttls = self._config.retry_ttls
            assert retry_ttls is not None  # with_defaults() guarantees this
            num_stages = len(retry_ttls)
            prefetch = self._config.prefetch
            assert prefetch is not None

            await channel.set_qos(prefetch_count=prefetch)
            main_queue, _retry_queues, _parking_queue = await declare_source_topology(
                channel, source, retry_ttls
            )
            dlx = await channel.declare_exchange(DLX_EXCHANGE, DLX_EXCHANGE_TYPE, durable=True)

            async def _on_message(message: AbstractIncomingMessage) -> None:
                await self._handle_delivery(
                    dlx, source, message, registry, max_retries, num_stages
                )

            consumer_tag = await main_queue.consume(_on_message)
            try:
                await self._closed_event.wait()
            finally:
                with contextlib.suppress(Exception):
                    if not channel.is_closed:
                        await main_queue.cancel(consumer_tag)
        finally:
            with contextlib.suppress(Exception):
                if not channel.is_closed:
                    await channel.close()

    # ------------------------------------------------------------------
    # Delivery handling
    # ------------------------------------------------------------------

    async def _handle_delivery(
        self,
        dlx: AbstractExchange,
        source: str,
        delivery: AbstractIncomingMessage,
        registry: HandlerRegistry,
        max_retries: int,
        num_stages: int,
    ) -> None:
        try:
            msg = codec.decode(delivery.body)
        except EnvelopeDecodeError:
            await self._terminal_reject_raw(dlx, source, delivery, FAILURE_REASON_DECODE_ERROR)
            return

        dead_letter = dead_letter_from_x_death(delivery.headers, source, num_stages)
        msg = replace(msg, dead_letter=dead_letter)
        retry_count = dead_letter.retry_count if dead_letter is not None else 0

        pre = decide_pre_handler(retry_count, max_retries)
        if pre.kind is OutcomeKind.REJECT:
            await self._terminal_reject_message(dlx, source, delivery, msg, pre.reason, num_stages)
            return

        handler = registry.handler_for(msg.message_type)
        if handler is None:
            await self._terminal_reject_message(
                dlx, source, delivery, msg, FAILURE_REASON_UNREGISTERED_MESSAGE_TYPE, num_stages
            )
            return

        try:
            await handler(msg)
        except asyncio.CancelledError:
            # Interruption (messagebus.consumer Section 1.1): never
            # explicitly acked/nacked by this adapter -- left for
            # RabbitMQ's own unacked-redelivery mechanics. Re-raise so the
            # cancellation is not silently swallowed.
            raise
        except Exception as exc:  # noqa: BLE001 -- handler outcome mapping is deliberately broad
            post = decide_post_handler(exc)
        else:
            post = decide_post_handler(None)

        if post.kind is OutcomeKind.ACK:
            with contextlib.suppress(Exception):
                # A failed ack here means the channel/connection died
                # concurrently; RabbitMQ will already redeliver this
                # delivery on its own once that happens, so the error is
                # deliberately ignored rather than surfaced.
                await delivery.ack()
        elif post.kind is OutcomeKind.REJECT:
            await self._terminal_reject_message(dlx, source, delivery, msg, post.reason, num_stages)
        else:  # OutcomeKind.NACK: transient failure, escalate to the next tiered-retry stage.
            await self._escalate_to_next_stage(
                dlx, source, delivery, msg, retry_count, num_stages
            )

    # ------------------------------------------------------------------
    # Retry-stage escalation (new in cycle 2)
    # ------------------------------------------------------------------

    async def _escalate_to_next_stage(
        self,
        dlx: AbstractExchange,
        source: str,
        delivery: AbstractIncomingMessage,
        msg: Message,
        retry_count: int,
        num_stages: int,
    ) -> None:
        """Route a transiently-failed ``delivery`` to the NEXT tiered-retry
        stage's queue: ``retry_count + 1`` (1-indexed), computed from the
        ``x-death``-derived ``retry_count`` already read for this delivery
        -- see this module's and ``messagebus.rabbitmq.deadletter``'s
        module docstrings for exactly how ``retry_count`` was derived and
        why this escalation step must be a manual publish rather than a
        native ``nack``.

        Under correct operation (``max_retries == num_stages``,
        ``messagebus.rabbitmq.decide.decide_pre_handler`` already having
        confirmed ``retry_count < max_retries`` before the ``Handler`` ever
        ran), ``retry_count + 1`` is always a validly-declared stage
        (``<= num_stages``). Defensively -- e.g. a misconfigured caller
        whose ``max_retries`` exceeds ``num_stages`` -- if the computed
        target stage would exceed the number of ACTUALLY declared stages,
        this instead terminally parks the message
        (``FAILURE_REASON_MAX_RETRIES_EXCEEDED``) rather than publishing to
        an undeclared stage queue.

        The delivery's body and headers (including any inherited
        ``x-death``) are forwarded unchanged: this manual publish itself
        deliberately does not touch ``x-death`` (see this module's
        docstring) -- the next NATIVE dead-letter event (this stage's own
        TTL expiry bouncing the message back onto ``MAIN_EXCHANGE``) is
        what extends it, exactly as RabbitMQ would for any other message
        already carrying an ``x-death`` header table.
        """
        next_stage = retry_count + 1
        if next_stage < 1 or next_stage > num_stages:
            await self._terminal_reject_message(
                dlx, source, delivery, msg, FAILURE_REASON_MAX_RETRIES_EXCEEDED, num_stages
            )
            return

        headers: dict[str, Any] = dict(delivery.headers) if delivery.headers else {}
        pub = aio_pika.Message(
            body=delivery.body,
            headers=headers or None,
            content_type=delivery.content_type,
            content_encoding=delivery.content_encoding,
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            message_id=delivery.message_id,
        )
        await self._publish_then_ack(
            dlx, delivery, pub, retry_stage_routing_key(source, next_stage)
        )

    # ------------------------------------------------------------------
    # Terminal (parking) routing
    # ------------------------------------------------------------------

    async def _terminal_reject_message(
        self,
        dlx: AbstractExchange,
        source: str,
        delivery: AbstractIncomingMessage,
        msg: Message,
        reason: str,
        num_stages: int,
    ) -> None:
        """Route a successfully-decoded ``msg`` directly to its source's
        parking queue, bypassing tiered-retry escalation entirely, then ack
        the original delivery off the main queue so it is never redelivered
        there again.

        See ``messagebus.rabbitmq.topology``'s and
        ``messagebus.rabbitmq.deadletter``'s module docstrings for why a
        manual republish (rather than a plain nack) is necessary to reach
        the parking queue, and for the at-least-once ordering
        (publish-then-ack) this depends on.
        """
        now = datetime.now(UTC)
        if msg.dead_letter is not None:
            retry_count = msg.dead_letter.retry_count
            original_routing_key = msg.dead_letter.original_routing_key
            history = msg.dead_letter.history
            retry_stage = msg.dead_letter.retry_stage
        else:
            retry_count = 1
            original_routing_key = source
            history = None
            retry_stage = 1

        dead_letter = DeadLetter(
            retry_count=retry_count,
            original_routing_key=original_routing_key,
            failure_reason=reason or _FALLBACK_TERMINAL_FAILURE_REASON,
            death_at=now,
            history=history,
            retry_stage=retry_stage,
            max_retry_stages=num_stages,
        )
        new_msg = replace(msg, dead_letter=dead_letter)

        try:
            body = codec.encode(new_msg)
        except Exception:
            # The message decoded successfully moments ago, so this should
            # be unreachable in practice; fall back to the raw-bytes path
            # rather than lose the message.
            await self._terminal_reject_raw(dlx, source, delivery, reason)
            return

        pub = aio_pika.Message(
            body=body,
            content_type=codec.CONTENT_TYPE,
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            message_id=new_msg.id,
            timestamp=now,
        )
        await self._publish_then_ack(dlx, delivery, pub, parking_routing_key(source))

    async def _terminal_reject_raw(
        self,
        dlx: AbstractExchange,
        source: str,
        delivery: AbstractIncomingMessage,
        reason: str,
    ) -> None:
        """Route a delivery that could not even be decoded as a valid
        envelope (``failure_reason == "decode_error"``) directly to its
        source's parking queue, forwarding the original raw bytes and AMQP
        headers unchanged (a valid ``dead_letter`` message cannot be
        embedded in a body that is not valid envelope protobuf in the first
        place) plus one extra, adapter-only AMQP header --
        ``HEADER_FAILURE_REASON`` -- so operators inspecting the parking
        queue out-of-band can still see why it was parked without needing
        to parse the (by definition unparseable) body.
        """
        headers: dict[str, Any] = dict(delivery.headers) if delivery.headers else {}
        headers[HEADER_FAILURE_REASON] = reason

        pub = aio_pika.Message(
            body=delivery.body,
            headers=headers,
            content_type=delivery.content_type,
            content_encoding=delivery.content_encoding,
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            message_id=delivery.message_id,
        )
        await self._publish_then_ack(dlx, delivery, pub, parking_routing_key(source))

    # ------------------------------------------------------------------
    # Shared publish-then-ack primitive
    # ------------------------------------------------------------------

    async def _publish_then_ack(
        self,
        dlx: AbstractExchange,
        delivery: AbstractIncomingMessage,
        pub: aio_pika.Message,
        routing_key: str,
    ) -> None:
        """Publish ``pub`` to ``dlx`` under ``routing_key``, and only once
        that publish has been confirmed, ack the original ``delivery`` off
        the main queue.

        This is the ONE mechanism this module uses for every non-ack
        outcome in cycle 2 -- terminal parking (unchanged from cycle 1) AND
        tiered-retry-stage escalation (new in cycle 2) alike -- since the
        main queue carries no native dead-letter arguments to fall back on
        (see this module's docstring).

        Publishing before acking (rather than the reverse) is deliberate:
        if the process crashes between the two steps, ``delivery`` is simply
        redelivered and this whole routing decision runs again (at-least-once
        -- a possible duplicate at ``routing_key``, never a lost message);
        acking first could lose the message entirely if the publish then
        failed.

        If the publish itself fails because the channel/connection died
        concurrently, ``delivery`` is left unacknowledged and RabbitMQ (via
        this adapter's transparent reconnect) will redeliver it.
        """
        try:
            await dlx.publish(pub, routing_key=routing_key)
        except Exception:
            return
        with contextlib.suppress(Exception):
            await delivery.ack()


__all__ = ["RabbitMQConsumer"]
