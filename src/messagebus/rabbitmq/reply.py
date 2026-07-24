"""Per-connection RabbitMQ reply-queue plumbing for RPC (``messagebus.rpc.
call``/Decision E).

Implements the CALLER side of Decision E's reply-queue scheme: ONE
exclusive, auto-delete queue per ``RabbitMQConnection`` -- lazily declared
on first use and bound to ``MAIN_EXCHANGE`` under its own broker-assigned
name -- reused across every ``call()`` any ``RabbitMQPublisher`` sharing
that connection makes. ``correlation_id`` disambiguates concurrent
in-flight calls; each gets its own reply slot (``asyncio.Future[Message]``)
that this class's single shared reply-consumer resolves by
``correlation_id``. An abandoned/timed-out call can never stall that shared
consumer: resolving a slot is a plain, non-blocking dict lookup + a
``future.done()``-guarded ``set_result`` -- never awaited, never able to
raise into the consumer's delivery-handling path.

This class satisfies ``messagebus.rpc.ReplyTransport`` structurally (no
inheritance); ``messagebus.rpc`` (core) knows nothing about aio-pika,
exclusive queues, or ``MAIN_EXCHANGE`` -- everything broker-specific lives
here, per this package's own DIP boundary.

--------------------------------------------------------------------------
Why the reply queue is bound to MAIN_EXCHANGE under its own name
--------------------------------------------------------------------------

Binding the exclusive reply queue to ``MAIN_EXCHANGE`` (the same topic
exchange every ordinary ``publish`` call publishes to) with its own
broker-assigned name as the exact-match routing key means ``reply_to`` is
just an ordinary destination string, symmetric with every other
``Message.reply_to``/routing-key concept this library already has -- a
responder's reply is an ordinary publish to a routing key, not a special
AMQP default-exchange path. The one thing a responder's publish MUST NOT
do is attempt to (re)declare a queue under that name (this queue's
exclusive/auto-delete shape would collide, at the AMQP protocol level,
with the durable, argument-free main-queue shape ``RabbitMQPublisher.
publish``'s auto-declare would otherwise try to declare for an unrecognized
destination) -- see ``messagebus.rabbitmq.publisher.RabbitMQPublisher.
publish_reply``, the dedicated, non-declaring publish path this adapter
uses for every RPC reply instead.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from aio_pika.abc import AbstractIncomingMessage, AbstractRobustChannel, AbstractRobustQueue

from messagebus import codec
from messagebus.errors import EnvelopeDecodeError
from messagebus.message import Message
from messagebus.rabbitmq.topology import MAIN_EXCHANGE

if TYPE_CHECKING:
    # Deferred (TYPE_CHECKING-only) import: RabbitMQConnection is only ever
    # used here as a type annotation (see this module's `from __future__
    # import annotations`), never actually constructed/called by name at
    # runtime -- avoids a real circular import with
    # messagebus.rabbitmq.connection, which imports THIS module to obtain
    # RabbitMQReplyTransport.
    from messagebus.rabbitmq.connection import RabbitMQConnection


class RabbitMQReplyTransport:
    """Satisfies ``messagebus.rpc.ReplyTransport`` structurally. Exactly
    one instance exists per ``RabbitMQConnection`` -- see
    ``RabbitMQConnection.reply_transport``, which lazily creates and caches
    it."""

    def __init__(self, connection: RabbitMQConnection) -> None:
        self._connection = connection
        self._lock = asyncio.Lock()
        self._channel: AbstractRobustChannel | None = None
        self._queue: AbstractRobustQueue | None = None
        self._pending: dict[str, asyncio.Future[Message]] = {}

    async def reply_destination(self) -> str:
        """Return this transport's shared reply queue's name, declaring
        and binding it (idempotently, on first call only) if necessary."""
        queue = await self._ensure_queue()
        return queue.name

    async def register_reply(self, correlation_id: str) -> asyncio.Future[Message]:
        """Reserve a reply slot for ``correlation_id``. See
        ``messagebus.rpc.ReplyTransport.register_reply`` for the full
        contract (MUST be called, and awaited, before the corresponding
        request is published)."""
        await self._ensure_queue()
        future: asyncio.Future[Message] = asyncio.get_running_loop().create_future()
        self._pending[correlation_id] = future
        return future

    def release_reply(self, correlation_id: str) -> None:
        """Release the reply slot reserved by ``register_reply``, if any.
        Idempotent; never awaited (see ``messagebus.rpc.ReplyTransport.
        release_reply`` for why this must stay synchronous and
        non-blocking)."""
        self._pending.pop(correlation_id, None)

    async def _ensure_queue(self) -> AbstractRobustQueue:
        async with self._lock:
            if self._queue is not None:
                return self._queue
            channel = await self._connection.channel(publisher_confirms=False)
            queue = await channel.declare_queue(exclusive=True, auto_delete=True)
            await queue.bind(MAIN_EXCHANGE, routing_key=queue.name)
            await queue.consume(self._on_reply)
            self._channel = channel
            self._queue = queue
            return queue

    async def _on_reply(self, message: AbstractIncomingMessage) -> None:
        """The single shared reply-consumer callback: decodes the incoming
        envelope and resolves whichever pending slot matches its
        ``correlation_id`` -- or drops it silently (never raises, never
        blocks) if no such slot exists, which is exactly the case for an
        already abandoned/timed-out/released call. Always acks (via
        ``message.process()``), since a reply is never redelivered/retried
        by this ephemeral queue."""
        async with message.process(ignore_processed=True):
            try:
                decoded = codec.decode(message.body)
            except EnvelopeDecodeError:
                return
            future = self._pending.get(decoded.correlation_id)
            if future is None or future.done():
                return
            future.set_result(decoded)


__all__ = ["RabbitMQReplyTransport"]
