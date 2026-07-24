"""Tests for messagebus.rabbitmq.reply.RabbitMQReplyTransport: the
CALLER-side half of Decision E's reply-queue-per-connection RPC scheme.

No live broker required: exercises reply_destination()/register_reply()/
release_reply() against fake channel/queue doubles, and simulates the
shared reply-consumer firing by invoking the recorded consumer callback
directly with an encoded envelope body.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any, cast

import pytest
from google.protobuf import wrappers_pb2
from google.protobuf.any_pb2 import Any as AnyProto

from messagebus import codec
from messagebus.message import Message
from messagebus.rabbitmq.connection import RabbitMQConnection
from messagebus.rabbitmq.reply import RabbitMQReplyTransport
from messagebus.rabbitmq.topology import MAIN_EXCHANGE


class FakeQueue:
    def __init__(self, name: str) -> None:
        self.name = name
        self.bound: list[tuple[str, str]] = []
        self.consumer_callback: Callable[[Any], Awaitable[Any]] | None = None

    async def bind(self, exchange: str, *, routing_key: str) -> None:
        self.bound.append((exchange, routing_key))

    async def consume(self, callback: Callable[[Any], Awaitable[Any]]) -> str:
        self.consumer_callback = callback
        return "consumer-tag"


class FakeChannel:
    def __init__(self, queue: FakeQueue) -> None:
        self._queue = queue
        self.declare_queue_calls: list[dict[str, Any]] = []

    async def declare_queue(
        self, *, exclusive: bool = False, auto_delete: bool = False
    ) -> FakeQueue:
        self.declare_queue_calls.append({"exclusive": exclusive, "auto_delete": auto_delete})
        return self._queue


class FakeConnection:
    def __init__(self, channel: FakeChannel) -> None:
        self._channel = channel
        self.channel_calls = 0

    async def channel(self, *, publisher_confirms: bool = True) -> FakeChannel:
        self.channel_calls += 1
        return self._channel


class FakeIncomingMessage:
    """Minimal stand-in for ``aio_pika.abc.AbstractIncomingMessage``:
    ``_on_reply`` only ever touches ``.body`` and the ``process()`` async
    context manager."""

    def __init__(self, body: bytes) -> None:
        self.body = body

    def process(self, *, ignore_processed: bool = False) -> FakeIncomingMessage:
        return self

    async def __aenter__(self) -> FakeIncomingMessage:
        return self

    async def __aexit__(self, *exc_info: object) -> bool:
        return False


def _encoded_reply(correlation_id: str, value: str = "pong") -> bytes:
    payload = AnyProto()
    payload.Pack(wrappers_pb2.StringValue(value=value))
    message = Message(
        id="018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21",
        message_type="google.protobuf.StringValue",
        payload=payload,
        created_at=datetime.now(UTC),
        correlation_id=correlation_id,
    )
    return codec.encode(message)


def _make_transport() -> tuple[RabbitMQReplyTransport, FakeConnection, FakeQueue]:
    queue = FakeQueue("amq.gen-reply-1234")
    channel = FakeChannel(queue)
    connection = FakeConnection(channel)
    transport = RabbitMQReplyTransport(cast(RabbitMQConnection, connection))
    return transport, connection, queue


class TestReplyDestination:
    @pytest.mark.asyncio
    async def test_declares_exclusive_autodelete_queue_bound_to_main_exchange(self) -> None:
        transport, _connection, queue = _make_transport()

        destination = await transport.reply_destination()

        assert destination == queue.name
        assert queue.bound == [(MAIN_EXCHANGE, queue.name)]

    @pytest.mark.asyncio
    async def test_is_lazily_created_and_cached_across_calls(self) -> None:
        transport, connection, _queue = _make_transport()

        first = await transport.reply_destination()
        second = await transport.reply_destination()
        third = await transport.register_reply("some-correlation-id")
        transport.release_reply("some-correlation-id")

        assert first == second
        assert connection.channel_calls == 1
        assert connection._channel.declare_queue_calls == [{"exclusive": True, "auto_delete": True}]
        assert third is not None  # register_reply reuses the same queue too


class TestRegisterReplyResolution:
    @pytest.mark.asyncio
    async def test_matching_correlation_id_resolves_the_future(self) -> None:
        transport, _connection, queue = _make_transport()
        await transport.reply_destination()  # ensure queue + consumer callback exist

        future = await transport.register_reply("corr-1")
        callback = queue.consumer_callback
        assert callback is not None

        await callback(FakeIncomingMessage(_encoded_reply("corr-1")))

        assert future.done()
        resolved = future.result()
        assert resolved.correlation_id == "corr-1"
        decoded = wrappers_pb2.StringValue()
        assert resolved.payload.Unpack(decoded)
        assert decoded.value == "pong"

    @pytest.mark.asyncio
    async def test_unknown_correlation_id_is_dropped_without_error(self) -> None:
        transport, _connection, queue = _make_transport()
        await transport.reply_destination()
        future = await transport.register_reply("corr-1")
        callback = queue.consumer_callback
        assert callback is not None

        # No exception, and the unrelated slot is left untouched.
        await callback(FakeIncomingMessage(_encoded_reply("some-other-corr-id")))

        assert not future.done()

    @pytest.mark.asyncio
    async def test_malformed_body_is_dropped_without_error(self) -> None:
        transport, _connection, queue = _make_transport()
        await transport.reply_destination()
        future = await transport.register_reply("corr-1")
        callback = queue.consumer_callback
        assert callback is not None

        await callback(FakeIncomingMessage(b"not a valid envelope"))

        assert not future.done()

    @pytest.mark.asyncio
    async def test_released_slot_is_never_resolved_by_a_late_reply(self) -> None:
        """An abandoned/timed-out call's slot, once released, must never
        be resolved by a reply that arrives afterwards -- the shared
        consumer callback must not raise or block either way."""
        transport, _connection, queue = _make_transport()
        await transport.reply_destination()

        future = await transport.register_reply("corr-1")
        transport.release_reply("corr-1")
        callback = queue.consumer_callback
        assert callback is not None

        # Must not raise, even though the slot is gone.
        late_reply = FakeIncomingMessage(_encoded_reply("corr-1", value="too late"))
        await callback(late_reply)

        assert not future.done()

    @pytest.mark.asyncio
    async def test_release_reply_is_idempotent(self) -> None:
        transport, _connection, _queue = _make_transport()
        await transport.reply_destination()
        await transport.register_reply("corr-1")

        transport.release_reply("corr-1")
        transport.release_reply("corr-1")  # must not raise
        transport.release_reply("never-registered")  # must not raise
