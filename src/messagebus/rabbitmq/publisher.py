"""RabbitMQ publisher adapter.

Implements ``messagebus.publisher.Publisher`` on top of a
``messagebus.rabbitmq.connection.RabbitMQConnection``. Its one job (SRP) is:
encode a ``Message`` as a wire envelope (``messagebus.codec`` -- the
``messagebus.envelope.v1.Envelope`` protobuf contract) and get it durably
onto ``MAIN_EXCHANGE``, with ``routing_key`` used verbatim as the topic
routing key. It never dials or closes a connection itself -- that is
``messagebus.rabbitmq.connection.RabbitMQConnection``'s concern.

Mirrors the Go adapter's ``bus/rabbitmq/publisher.go``, but relies on
aio-pika's channel-level publisher-confirms support (enabled by default,
``publisher_confirms=True``) rather than manually tracking a confirmation
channel: each ``publish`` call awaits the broker's confirmation of that
specific publish before returning, and any nack/failure raises straight out
of ``exchange.publish`` to the caller (per
``messagebus.connection.Connection``'s "the caller's in-flight publish...
possibly failing and needing to be retried by the caller" contract).

--------------------------------------------------------------------------
Cycle-2 rebuild: publish-time auto-declare (the "publish-auto-declare race
fix", item 7 of the PY-RABBIT-REBUILD brief)
--------------------------------------------------------------------------

Cycle 1's ``RabbitMQPublisher`` declared only ``MAIN_EXCHANGE`` itself; a
destination's actual queue/binding topology (main/retry/parking queues) was
declared exclusively by ``RabbitMQConsumer.consume`` -- see
``messagebus.rabbitmq.topology``'s module docstring for the gotcha this
created: a ``publish`` call that raced ahead of any consumer's own
``consume`` call for that destination had nowhere durable to be routed
(``MAIN_EXCHANGE`` silently drops a message published under a routing key
no queue is yet bound to).

Cycle 2 closes that race here: ``publish`` now also takes this adapter's
``Config`` (specifically ``config.retry_ttls``, needed to declare the
tiered-retry topology's per-stage TTLs) and, the FIRST time it publishes to
a given ``routing_key`` (destination), calls
``messagebus.rabbitmq.topology.declare_source_topology`` for it before
publishing -- idempotently and with no sleep/retry loop, exactly the same
declaration ``Consumer.consume`` already performs for a source. Every
destination this publisher has already declared once is cached
(``self._declared_destinations``) so subsequent publishes to it skip the
extra declare round-trip.

Cycle-2 note: ``Message.headers`` values are now ``google.protobuf.Any``
(cycle 1: bare strings). The authoritative copy of headers travels inside
the encoded envelope body itself; this adapter additionally mirrors them
onto native AMQP message headers (each value serialized to raw ``bytes``
via ``Any.SerializeToString()``) purely as a best-effort convenience for
out-of-band broker tooling (e.g. management-UI header inspection, header
based bindings) -- no code in this package ever reads that AMQP-native
header table back to reconstruct a ``Message``; decode always
re-derives headers from the envelope body via ``messagebus.codec.decode``.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping

import aio_pika
from aio_pika.abc import AbstractExchange, AbstractRobustChannel
from google.protobuf.any_pb2 import Any as AnyProto
from pamqp.common import FieldValue

from messagebus import codec
from messagebus.message import Message
from messagebus.rabbitmq.config import Config
from messagebus.rabbitmq.connection import RabbitMQConnection
from messagebus.rabbitmq.topology import (
    MAIN_EXCHANGE,
    MAIN_EXCHANGE_TYPE,
    declare_source_topology,
)


def _encode_amqp_headers(headers: Mapping[str, AnyProto]) -> dict[str, FieldValue]:
    """Serialize each ``google.protobuf.Any`` header value to raw bytes, the
    only representation AMQP's header table can carry for an arbitrary
    typed proto value. See this module's docstring for why this is a
    best-effort mirror only, never the authoritative source of truth."""
    return {key: value.SerializeToString() for key, value in headers.items()}


def _build_amqp_message(message: Message) -> aio_pika.Message:
    """Encode ``message`` as the wire envelope and wrap it in an
    ``aio_pika.Message`` with the same AMQP-native property/header mirror
    every publish path (ordinary ``publish`` and the RPC-only
    ``publish_reply`` alike) uses."""
    body = codec.encode(message)
    return aio_pika.Message(
        body=body,
        content_type=codec.CONTENT_TYPE,
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        message_id=message.id,
        timestamp=message.created_at,
        correlation_id=message.correlation_id or None,
        headers=_encode_amqp_headers(message.headers) if message.headers else None,
    )


class RabbitMQPublisher:
    """Publishes ``Message`` instances to ``MAIN_EXCHANGE`` over a
    ``RabbitMQConnection``, auto-declaring each destination's full tiered-
    retry topology the first time it is published to.

    Satisfies ``messagebus.publisher.Publisher`` structurally.

    Caches a single channel/exchange handle and serializes ``publish`` calls
    behind a lock, mirroring the Go adapter's ``Publisher`` (which caches a
    single confirm-mode channel guarded by a mutex) for the same reason: a
    small amount of throughput is traded for a much simpler, obviously
    correct confirmation model. Callers needing higher publish throughput
    should use multiple ``RabbitMQPublisher`` instances sharing one
    ``RabbitMQConnection``.
    """

    def __init__(self, connection: RabbitMQConnection, config: Config) -> None:
        self._connection = connection
        self._config = config.with_defaults()
        self._lock = asyncio.Lock()
        self._channel: AbstractRobustChannel | None = None
        self._exchange: AbstractExchange | None = None
        self._declared_destinations: set[str] = set()

    async def publish(self, routing_key: str, message: Message) -> None:
        """Publish ``message`` to ``routing_key`` on ``MAIN_EXCHANGE``.

        The first time this publisher publishes to a given ``routing_key``,
        it first (idempotently) declares that destination's full tiered-
        retry topology -- see this module's docstring.

        Returns once RabbitMQ has confirmed durable acceptance of the
        message (publisher confirms, not merely that the TCP write
        succeeded).
        """
        pub = _build_amqp_message(message)

        async with self._lock:
            channel = await self._channel_handle()
            exchange = await self._exchange_handle(channel)
            if routing_key not in self._declared_destinations:
                retry_ttls = self._config.retry_ttls
                assert retry_ttls is not None  # with_defaults() guarantees this
                await declare_source_topology(channel, routing_key, retry_ttls)
                self._declared_destinations.add(routing_key)
            await self._publish_raw(channel, exchange, pub, routing_key)

    async def publish_reply(self, routing_key: str, message: Message) -> None:
        """Publish an RPC reply (``messagebus.rpc.ReplyPublisher``)
        directly to ``MAIN_EXCHANGE`` under ``routing_key`` -- a caller's
        ``messagebus.rpc.ReplyTransport.reply_destination()`` value --
        WITHOUT this adapter's ordinary per-destination topology
        auto-declare (unlike ``publish``): ``routing_key`` here always
        names an already-existing, caller-owned exclusive/auto-delete
        reply queue (see ``messagebus.rabbitmq.reply``), which this
        responder does not own and must never attempt to (re)declare --
        doing so under this adapter's own durable, argument-free
        main-queue shape would be a hard AMQP protocol error (a queue
        argument mismatch against the caller's exclusive/auto-delete
        queue of the same name), not a harmless no-op.
        """
        pub = _build_amqp_message(message)

        async with self._lock:
            channel = await self._channel_handle()
            exchange = await self._exchange_handle(channel)
            await self._publish_raw(channel, exchange, pub, routing_key)

    async def reply_destination(self) -> str:
        """``messagebus.rpc.ReplyTransport.reply_destination``: delegates
        to this publisher's ``RabbitMQConnection``'s single, shared
        ``RabbitMQReplyTransport`` (Decision E: one exclusive, auto-delete
        reply queue per CONNECTION, not per publisher)."""
        transport = await self._connection.reply_transport()
        return await transport.reply_destination()

    async def register_reply(self, correlation_id: str) -> asyncio.Future[Message]:
        """``messagebus.rpc.ReplyTransport.register_reply``: delegates to
        this publisher's ``RabbitMQConnection``'s shared
        ``RabbitMQReplyTransport``."""
        transport = await self._connection.reply_transport()
        return await transport.register_reply(correlation_id)

    def release_reply(self, correlation_id: str) -> None:
        """``messagebus.rpc.ReplyTransport.release_reply``: delegates to
        this publisher's ``RabbitMQConnection``'s shared
        ``RabbitMQReplyTransport``, if one has already been created (it
        always has been, by the time this is called -- see
        ``RabbitMQConnection.reply_transport_if_created``). Deliberately
        synchronous, matching the protocol method it implements."""
        transport = self._connection.reply_transport_if_created()
        if transport is not None:
            transport.release_reply(correlation_id)

    async def _publish_raw(
        self,
        channel: AbstractRobustChannel,
        exchange: AbstractExchange,
        pub: aio_pika.Message,
        routing_key: str,
    ) -> None:
        """Shared tail end of ``publish``/``publish_reply``: publish
        ``pub`` to ``exchange`` under ``routing_key``, invalidating the
        cached channel/exchange on any failure so the next call obtains a
        fresh one. Held under ``self._lock`` by the caller."""
        try:
            await exchange.publish(pub, routing_key=routing_key)
        except Exception:
            await self._invalidate()
            raise

    async def close(self) -> None:
        """Release the cached channel, if any. Idempotent."""
        async with self._lock:
            await self._invalidate()

    async def _channel_handle(self) -> AbstractRobustChannel:
        """Return the cached channel, (re)creating it via the connection if
        necessary. Held under ``self._lock`` by the caller."""
        if self._channel is None or self._channel.is_closed:
            self._channel = await self._connection.channel(publisher_confirms=True)
            self._exchange = None
            self._declared_destinations.clear()
        return self._channel

    async def _exchange_handle(self, channel: AbstractRobustChannel) -> AbstractExchange:
        """Return the cached exchange handle, declaring it via ``channel``
        if necessary. Held under ``self._lock`` by the caller."""
        if self._exchange is None:
            self._exchange = await channel.declare_exchange(
                MAIN_EXCHANGE, MAIN_EXCHANGE_TYPE, durable=True
            )
        return self._exchange

    async def _invalidate(self) -> None:
        """Drop the cached channel/exchange so the next ``publish`` call
        obtains a fresh one via the connection. Held under ``self._lock`` by
        the caller."""
        if self._channel is not None and not self._channel.is_closed:
            await self._channel.close()
        self._channel = None
        self._exchange = None
        self._declared_destinations.clear()
