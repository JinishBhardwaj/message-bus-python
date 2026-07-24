"""RabbitMQ connection lifecycle adapter.

Implements ``messagebus.connection.Connection`` on top of aio-pika's
"robust" connection, and is the ONLY type in this adapter responsible for
dialing, closing, and transparently recovering that connection (SRP).
``RabbitMQPublisher`` and ``RabbitMQConsumer`` (``publisher.py``,
``consumer.py``) never dial or close a connection themselves; they only ever
ask a ``RabbitMQConnection`` for a fresh channel via ``channel``.

Mirrors the Go adapter's ``bus/rabbitmq/connection.go``, but delegates the
actual reconnect-on-drop mechanics to aio-pika's built-in
``aio_pika.connect_robust``/``RobustChannel`` machinery rather than
reimplementing a watch loop: a ``RobustConnection`` automatically redials on
drop, and any ``RobustChannel``/``RobustQueue``/``RobustExchange`` obtained
from it automatically replays its own declare/bind/consume calls once the
connection is back (aio-pika's "robust" contract, ``robust=True`` by
default) -- which is exactly what
``messagebus.connection.Connection``'s "Reconnect contract" docstring
requires ("re-establish... any broker-side topology it depends on... without
requiring the caller to notice"). This adapter only adds one thing on top:
re-declaring the two FIXED exchanges (which are declared on a throwaway
bootstrap channel, not a long-lived robust one) after every automatic
reconnect, mirroring the Go adapter's ``watch()`` loop.
"""

from __future__ import annotations

import asyncio
from typing import cast

import aio_pika
from aio_pika.abc import AbstractRobustChannel, AbstractRobustConnection

from messagebus.rabbitmq.errors import ClosedError
from messagebus.rabbitmq.reply import RabbitMQReplyTransport
from messagebus.rabbitmq.topology import declare_fixed_topology


async def _open_channel(
    connection: AbstractRobustConnection, *, publisher_confirms: bool
) -> AbstractRobustChannel:
    """Open a fresh robust channel on ``connection``.

    ``AbstractRobustConnection.channel`` is declared (and, per aio-pika's
    "channel = await connection.channel()" idiom, behaves) as returning an
    ``AbstractRobustChannel``, but aio-pika's own type stubs type the
    *result of awaiting it* as the less-specific ``AbstractChannel`` (a stub
    imprecision -- at runtime the awaited value is the exact same
    ``AbstractRobustChannel`` instance). ``cast`` documents that gap rather
    than silencing it with a blanket ``# type: ignore``.
    """
    channel = await connection.channel(publisher_confirms=publisher_confirms)
    return cast(AbstractRobustChannel, channel)


class RabbitMQConnection:
    """Provider connection lifecycle backed by a single aio-pika
    ``AbstractRobustConnection``.

    Satisfies ``messagebus.connection.Connection`` structurally (it is a
    ``typing.Protocol``): any object with matching ``connect``/``close``/
    ``is_connected`` async methods satisfies it, no inheritance required.
    """

    def __init__(self, url: str, *, reconnect_interval: float = 5.0) -> None:
        self._url = url
        self._reconnect_interval = reconnect_interval
        self._lock = asyncio.Lock()
        self._connection: AbstractRobustConnection | None = None
        self._closed = False
        self._reply_transport: RabbitMQReplyTransport | None = None
        self._reply_transport_lock = asyncio.Lock()

    async def connect(self) -> None:
        """Establish the connection and declare the two fixed exchanges.
        Idempotent: a no-op if already connected."""
        async with self._lock:
            if self._connection is not None and not self._connection.is_closed:
                return
            self._closed = False
            # reconnect_interval is a genuine aio-pika RobustConnection
            # constructor kwarg forwarded through **kwargs; the connect_robust
            # overloads in aio-pika's stubs don't model it explicitly.
            connection = await aio_pika.connect_robust(  # type: ignore[call-overload]
                self._url, reconnect_interval=self._reconnect_interval
            )
            connection.reconnect_callbacks.add(self._on_reconnect)
            await self._declare_fixed_topology(connection)
            self._connection = connection

    async def close(self) -> None:
        """Close the connection. Idempotent if already closed or never
        connected."""
        async with self._lock:
            self._closed = True
            connection = self._connection
            self._connection = None
        if connection is not None and not connection.is_closed:
            await connection.close()

    async def is_connected(self) -> bool:
        """Best-effort snapshot of current connection state."""
        return self._connection is not None and not self._connection.is_closed

    async def channel(self, *, publisher_confirms: bool = True) -> AbstractRobustChannel:
        """Return a fresh robust channel on the underlying connection,
        connecting first if necessary.

        Not part of the core ``Connection`` protocol -- this is the
        adapter-internal extension ``RabbitMQPublisher``/``RabbitMQConsumer``
        use to obtain an AMQP channel, mirroring the Go adapter's
        ``Connection.WaitForChannel``. Raises ``ClosedError`` if ``close``
        has already been called.
        """
        if self._closed:
            raise ClosedError("rabbitmq: connection closed")
        if self._connection is None or self._connection.is_closed:
            await self.connect()
        assert self._connection is not None
        return await _open_channel(self._connection, publisher_confirms=publisher_confirms)

    async def reply_transport(self) -> RabbitMQReplyTransport:
        """Return this connection's single, lazily-created
        ``RabbitMQReplyTransport`` -- Decision E's "one exclusive,
        auto-delete reply queue per CONNECTION" -- creating it on first
        call and caching it for the lifetime of this ``RabbitMQConnection``.
        Every ``RabbitMQPublisher`` sharing this connection delegates its
        ``messagebus.rpc.ReplyTransport`` methods to this SAME instance, so
        every ``call()`` made through any of them shares one reply queue,
        as Decision E requires. Not part of the core ``Connection``
        protocol -- an adapter-internal extension, like ``channel``."""
        async with self._reply_transport_lock:
            if self._reply_transport is None:
                self._reply_transport = RabbitMQReplyTransport(self)
            return self._reply_transport

    def reply_transport_if_created(self) -> RabbitMQReplyTransport | None:
        """Return this connection's ``RabbitMQReplyTransport`` WITHOUT
        creating one -- ``None`` if ``reply_transport`` has never been
        awaited yet. Synchronous and non-blocking on purpose: used by
        ``RabbitMQPublisher.release_reply`` (``messagebus.rpc.
        ReplyTransport.release_reply`` MUST itself stay synchronous -- see
        that protocol method's docstring), which only ever runs after
        ``reply_transport`` has already been awaited at least once earlier
        in the same ``call()`` (via ``reply_destination``/
        ``register_reply``), so the ``None`` case is purely defensive."""
        return self._reply_transport

    async def _on_reconnect(self, connection: AbstractRobustConnection) -> None:
        """Registered as an aio-pika ``reconnect_callbacks`` entry; fires
        after every automatic reconnect (never on the initial ``connect``)
        to re-declare the fixed exchanges in case the broker itself was
        restarted and lost them -- mirroring the Go adapter's ``watch()``
        loop. Per-source queue topology does not need this: it lives on
        long-lived robust channels/queues that replay their own
        declare/bind/consume calls automatically.
        """
        await self._declare_fixed_topology(connection)

    async def _declare_fixed_topology(self, connection: AbstractRobustConnection) -> None:
        channel = await _open_channel(connection, publisher_confirms=False)
        try:
            await declare_fixed_topology(channel)
        finally:
            await channel.close()
