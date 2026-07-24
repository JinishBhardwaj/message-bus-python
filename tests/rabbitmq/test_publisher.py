"""Tests for messagebus.rabbitmq.publisher.RabbitMQPublisher, including the
cycle-2 publish-time auto-declare ("publish-auto-declare race fix").

No live broker required: exercises publish()/close() against fake
connection/channel/exchange/queue doubles that record calls.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import Any, cast

import pytest
from google.protobuf.any_pb2 import Any as AnyProto

from messagebus import codec
from messagebus.message import Message
from messagebus.rabbitmq.config import Config
from messagebus.rabbitmq.connection import RabbitMQConnection
from messagebus.rabbitmq.publisher import RabbitMQPublisher
from messagebus.rabbitmq.topology import MAIN_EXCHANGE

SOURCE = "orders.created"


class FakeExchange:
    def __init__(self, *, fail: bool = False) -> None:
        self.published: list[tuple[Any, str]] = []
        self.fail = fail

    async def publish(
        self,
        message: Any,
        routing_key: str = "",
        *,
        mandatory: bool = True,
        immediate: bool = False,
        timeout: float | None = None,
    ) -> None:
        if self.fail:
            raise RuntimeError("nacked")
        self.published.append((message, routing_key))


class FakeQueue:
    def __init__(self, name: str) -> None:
        self.name = name
        self.bound: list[tuple[str, str]] = []

    async def bind(self, exchange: str, routing_key: str, **_: Any) -> None:
        self.bound.append((exchange, routing_key))


class FakeChannel:
    def __init__(self, exchange: FakeExchange) -> None:
        self._exchange = exchange
        self.is_closed = False
        self.close_calls = 0
        self.declare_exchange_calls: list[tuple[str, Any, bool]] = []
        self.declare_queue_calls: list[dict[str, Any]] = []

    async def declare_exchange(
        self, name: str, exchange_type: Any, *, durable: bool = False
    ) -> FakeExchange:
        self.declare_exchange_calls.append((name, exchange_type, durable))
        return self._exchange

    async def declare_queue(
        self, name: str, *, durable: bool = False, arguments: dict[str, Any] | None = None
    ) -> FakeQueue:
        self.declare_queue_calls.append({"name": name, "durable": durable, "arguments": arguments})
        return FakeQueue(name)

    async def close(self) -> None:
        self.close_calls += 1
        self.is_closed = True


class FakeReplyTransport:
    """Stands in for ``messagebus.rabbitmq.reply.RabbitMQReplyTransport``,
    recording delegated calls without any real queue/consumer machinery --
    see ``messagebus.rabbitmq.reply``'s own tests for that machinery."""

    def __init__(self) -> None:
        self.register_calls: list[str] = []
        self.release_calls: list[str] = []

    async def reply_destination(self) -> str:
        return "reply.amq-gen-1234"

    async def register_reply(self, correlation_id: str) -> asyncio.Future[Message]:
        self.register_calls.append(correlation_id)
        return asyncio.get_running_loop().create_future()

    def release_reply(self, correlation_id: str) -> None:
        self.release_calls.append(correlation_id)


class FakeConnection:
    def __init__(self, channels: list[FakeChannel]) -> None:
        self._channels = list(channels)
        self.channel_calls = 0
        self.reply_transport_instance = FakeReplyTransport()
        self.reply_transport_calls = 0

    async def channel(self, *, publisher_confirms: bool = True) -> FakeChannel:
        self.channel_calls += 1
        return self._channels[min(self.channel_calls - 1, len(self._channels) - 1)]

    async def reply_transport(self) -> FakeReplyTransport:
        self.reply_transport_calls += 1
        return self.reply_transport_instance

    def reply_transport_if_created(self) -> FakeReplyTransport | None:
        return self.reply_transport_instance if self.reply_transport_calls else None


def _config() -> Config:
    return Config(url="amqp://guest:guest@localhost/")


def _payload() -> AnyProto:
    any_proto = AnyProto()
    any_proto.type_url = "type.googleapis.com/acme.billing.v1.InvoiceCreated"
    any_proto.value = b"order_id=A-1029"
    return any_proto


def _header_value() -> AnyProto:
    any_proto = AnyProto()
    any_proto.type_url = "type.googleapis.com/google.protobuf.StringValue"
    any_proto.value = b"\n\x08acme-co"
    return any_proto


def _make_message() -> Message:
    return Message(
        id="018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21",
        message_type="acme.billing.v1.InvoiceCreated",
        payload=_payload(),
        created_at=datetime.now(UTC),
        correlation_id="req-1",
        headers={"tenant": _header_value()},
    )


@pytest.mark.asyncio
async def test_publish_sends_encoded_envelope_to_main_exchange() -> None:
    exchange = FakeExchange()
    channel = FakeChannel(exchange)
    connection = FakeConnection([channel])
    publisher = RabbitMQPublisher(cast(RabbitMQConnection, connection), _config())

    msg = _make_message()
    await publisher.publish(SOURCE, msg)

    assert channel.declare_exchange_calls[0][0] == MAIN_EXCHANGE
    assert channel.declare_exchange_calls[0][2] is True

    assert len(exchange.published) == 1
    pub, routing_key = exchange.published[0]
    assert routing_key == SOURCE
    assert pub.body == codec.encode(msg)
    assert pub.content_type == codec.CONTENT_TYPE
    assert pub.message_id == msg.id
    assert pub.correlation_id == "req-1"
    assert dict(pub.headers) == {"tenant": _header_value().SerializeToString()}


@pytest.mark.asyncio
async def test_first_publish_to_a_destination_auto_declares_its_topology() -> None:
    """Cycle-2 "publish-auto-declare race fix": the first publish() to a
    given routing_key declares that destination's full source topology
    (main + retry-stage queues + parking) before publishing, so a publish
    that races ahead of any consumer's own declare is not silently
    dropped."""
    exchange = FakeExchange()
    channel = FakeChannel(exchange)
    connection = FakeConnection([channel])
    publisher = RabbitMQPublisher(cast(RabbitMQConnection, connection), _config())

    await publisher.publish(SOURCE, _make_message())

    declared_names = [call["name"] for call in channel.declare_queue_calls]
    assert declared_names == [
        SOURCE,
        "orders.created.retry.1",
        "orders.created.retry.2",
        "orders.created.retry.3",
        "orders.created.parking",
    ]


@pytest.mark.asyncio
async def test_second_publish_to_same_destination_does_not_redeclare() -> None:
    exchange = FakeExchange()
    channel = FakeChannel(exchange)
    connection = FakeConnection([channel])
    publisher = RabbitMQPublisher(cast(RabbitMQConnection, connection), _config())

    await publisher.publish(SOURCE, _make_message())
    declare_count_after_first = len(channel.declare_queue_calls)
    await publisher.publish(SOURCE, _make_message())

    assert len(channel.declare_queue_calls) == declare_count_after_first


@pytest.mark.asyncio
async def test_publish_to_a_different_destination_declares_it_separately() -> None:
    exchange = FakeExchange()
    channel = FakeChannel(exchange)
    connection = FakeConnection([channel])
    publisher = RabbitMQPublisher(cast(RabbitMQConnection, connection), _config())

    await publisher.publish(SOURCE, _make_message())
    await publisher.publish("shipments.created", _make_message())

    declared_names = [call["name"] for call in channel.declare_queue_calls]
    assert "shipments.created" in declared_names
    assert SOURCE in declared_names


@pytest.mark.asyncio
async def test_publish_reuses_cached_channel_and_exchange() -> None:
    exchange = FakeExchange()
    channel = FakeChannel(exchange)
    connection = FakeConnection([channel])
    publisher = RabbitMQPublisher(cast(RabbitMQConnection, connection), _config())

    await publisher.publish(SOURCE, _make_message())
    await publisher.publish(SOURCE, _make_message())

    assert connection.channel_calls == 1
    assert len(channel.declare_exchange_calls) == 1
    assert len(exchange.published) == 2


@pytest.mark.asyncio
async def test_publish_failure_invalidates_channel_for_next_attempt() -> None:
    failing_exchange = FakeExchange(fail=True)
    failing_channel = FakeChannel(failing_exchange)
    healthy_exchange = FakeExchange()
    healthy_channel = FakeChannel(healthy_exchange)
    connection = FakeConnection([failing_channel, healthy_channel])
    publisher = RabbitMQPublisher(cast(RabbitMQConnection, connection), _config())

    with pytest.raises(RuntimeError):
        await publisher.publish(SOURCE, _make_message())
    assert failing_channel.close_calls == 1

    await publisher.publish(SOURCE, _make_message())
    assert connection.channel_calls == 2
    assert len(healthy_exchange.published) == 1


@pytest.mark.asyncio
async def test_close_is_idempotent() -> None:
    exchange = FakeExchange()
    channel = FakeChannel(exchange)
    connection = FakeConnection([channel])
    publisher = RabbitMQPublisher(cast(RabbitMQConnection, connection), _config())

    await publisher.publish(SOURCE, _make_message())
    await publisher.close()
    await publisher.close()

    assert channel.close_calls == 1


# --------------------------------------------------------------------------
# RPC: publish_reply() and the ReplyTransport delegate methods
# (messagebus.rpc.RPCPublisher/ReplyPublisher)
# --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_publish_reply_does_not_auto_declare_topology() -> None:
    """Unlike publish(), publish_reply() must NEVER declare a queue under
    routing_key -- see messagebus.rabbitmq.publisher.RabbitMQPublisher.
    publish_reply's docstring for why that would be a hard AMQP protocol
    error against a caller's already-declared exclusive reply queue."""
    exchange = FakeExchange()
    channel = FakeChannel(exchange)
    connection = FakeConnection([channel])
    publisher = RabbitMQPublisher(cast(RabbitMQConnection, connection), _config())

    reply = _make_message()
    await publisher.publish_reply("reply.amq-gen-1234", reply)

    assert channel.declare_queue_calls == []
    assert len(exchange.published) == 1
    pub, routing_key = exchange.published[0]
    assert routing_key == "reply.amq-gen-1234"
    assert pub.body == codec.encode(reply)
    assert pub.correlation_id == "req-1"


@pytest.mark.asyncio
async def test_publish_reply_reuses_the_same_cached_channel_and_exchange_as_publish() -> None:
    exchange = FakeExchange()
    channel = FakeChannel(exchange)
    connection = FakeConnection([channel])
    publisher = RabbitMQPublisher(cast(RabbitMQConnection, connection), _config())

    await publisher.publish(SOURCE, _make_message())
    await publisher.publish_reply("reply.amq-gen-1234", _make_message())

    assert connection.channel_calls == 1
    assert len(channel.declare_exchange_calls) == 1


@pytest.mark.asyncio
async def test_publish_reply_failure_invalidates_channel() -> None:
    failing_exchange = FakeExchange(fail=True)
    failing_channel = FakeChannel(failing_exchange)
    connection = FakeConnection([failing_channel])
    publisher = RabbitMQPublisher(cast(RabbitMQConnection, connection), _config())

    with pytest.raises(RuntimeError):
        await publisher.publish_reply("reply.amq-gen-1234", _make_message())

    assert failing_channel.close_calls == 1


@pytest.mark.asyncio
async def test_reply_destination_delegates_to_connections_reply_transport() -> None:
    connection = FakeConnection([FakeChannel(FakeExchange())])
    publisher = RabbitMQPublisher(cast(RabbitMQConnection, connection), _config())

    destination = await publisher.reply_destination()

    assert destination == "reply.amq-gen-1234"
    assert connection.reply_transport_calls == 1


@pytest.mark.asyncio
async def test_register_reply_delegates_to_connections_reply_transport() -> None:
    connection = FakeConnection([FakeChannel(FakeExchange())])
    publisher = RabbitMQPublisher(cast(RabbitMQConnection, connection), _config())

    future = await publisher.register_reply("corr-1")

    assert connection.reply_transport_instance.register_calls == ["corr-1"]
    assert not future.done()


@pytest.mark.asyncio
async def test_release_reply_delegates_when_transport_already_created() -> None:
    connection = FakeConnection([FakeChannel(FakeExchange())])
    publisher = RabbitMQPublisher(cast(RabbitMQConnection, connection), _config())

    await publisher.register_reply("corr-1")  # forces reply_transport() creation
    publisher.release_reply("corr-1")

    assert connection.reply_transport_instance.release_calls == ["corr-1"]


def test_release_reply_is_a_no_op_when_transport_was_never_created() -> None:
    connection = FakeConnection([FakeChannel(FakeExchange())])
    publisher = RabbitMQPublisher(cast(RabbitMQConnection, connection), _config())

    # Must not raise even though reply_transport() was never awaited.
    publisher.release_reply("corr-1")

    assert connection.reply_transport_instance.release_calls == []
