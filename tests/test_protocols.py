"""Tests that Publisher/Consumer/Connection/HandlerRegistry are
structurally satisfied by plain duck-typed implementations, with no
inheritance required -- this is the point of using typing.Protocol to
mirror Go's implicit interfaces.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime

import pytest
from google.protobuf.any_pb2 import Any as AnyProto

from messagebus.connection import Connection
from messagebus.consumer import FAILURE_REASON_UNREGISTERED_MESSAGE_TYPE, Consumer
from messagebus.errors import PoisonMessageError
from messagebus.message import Message
from messagebus.publisher import Publisher
from messagebus.registry import Handler, HandlerRegistry

MESSAGE_ID = "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21"


class FakePublisher:
    def __init__(self) -> None:
        self.published: list[tuple[str, Message]] = []
        self.closed = False

    async def publish(self, routing_key: str, message: Message) -> None:
        self.published.append((routing_key, message))

    async def close(self) -> None:
        self.closed = True


class FakeRegistry:
    def __init__(self, handlers: dict[str, Handler] | None = None) -> None:
        self._handlers = handlers or {}

    def handler_for(self, message_type: str) -> Handler | None:
        return self._handlers.get(message_type)


class FakeConsumer:
    def __init__(self) -> None:
        self.closed = False
        self.consumed_from: list[str] = []

    async def consume(
        self,
        sources: Sequence[str],
        registry: HandlerRegistry,
        *,
        max_retries: int = 5,
    ) -> None:
        self.consumed_from.extend(sources)

    async def close(self) -> None:
        self.closed = True


class FakeConnection:
    def __init__(self) -> None:
        self._connected = False

    async def connect(self) -> None:
        self._connected = True

    async def close(self) -> None:
        self._connected = False

    async def is_connected(self) -> bool:
        return self._connected


def _make_message(message_type: str = "acme.billing.v1.InvoiceCreated") -> Message:
    payload = AnyProto()
    payload.type_url = f"type.googleapis.com/{message_type}"
    return Message(
        id=MESSAGE_ID,
        message_type=message_type,
        payload=payload,
        created_at=datetime.now(UTC),
    )


def test_fake_publisher_satisfies_protocol_without_inheritance() -> None:
    publisher: Publisher = FakePublisher()
    assert isinstance(publisher, Publisher)


def test_fake_consumer_satisfies_protocol_without_inheritance() -> None:
    consumer: Consumer = FakeConsumer()
    assert isinstance(consumer, Consumer)


def test_fake_registry_satisfies_handler_registry_protocol() -> None:
    registry: HandlerRegistry = FakeRegistry()
    assert isinstance(registry, HandlerRegistry)


def test_fake_connection_satisfies_protocol_without_inheritance() -> None:
    connection: Connection = FakeConnection()
    assert isinstance(connection, Connection)


@pytest.mark.asyncio
async def test_publisher_publish_and_close() -> None:
    publisher = FakePublisher()
    msg = _make_message()
    await publisher.publish("orders.created", msg)
    assert publisher.published == [("orders.created", msg)]
    await publisher.close()
    assert publisher.closed


@pytest.mark.asyncio
async def test_connection_lifecycle() -> None:
    conn = FakeConnection()
    assert await conn.is_connected() is False
    await conn.connect()
    assert await conn.is_connected() is True
    await conn.close()
    assert await conn.is_connected() is False


@pytest.mark.asyncio
async def test_consume_accepts_multiple_sources_and_a_registry() -> None:
    consumer = FakeConsumer()
    registry = FakeRegistry()
    await consumer.consume(["orders.created", "orders.cancelled"], registry)
    assert consumer.consumed_from == ["orders.created", "orders.cancelled"]


@pytest.mark.asyncio
async def test_handler_success_signalled_by_normal_return() -> None:
    calls: list[Message] = []

    async def handler(message: Message) -> None:
        calls.append(message)

    msg = _make_message()
    await handler(msg)
    assert calls == [msg]


@pytest.mark.asyncio
async def test_handler_poison_signalled_by_poison_message_error() -> None:
    async def handler(message: Message) -> None:
        raise PoisonMessageError("payload_decode_error")

    with pytest.raises(PoisonMessageError):
        await handler(_make_message())


@pytest.mark.asyncio
async def test_handler_transient_failure_signalled_by_other_exception() -> None:
    async def handler(message: Message) -> None:
        raise TimeoutError("downstream dependency timed out")

    with pytest.raises(TimeoutError):
        await handler(_make_message())


def test_registry_returns_none_for_unregistered_message_type() -> None:
    registry: HandlerRegistry = FakeRegistry()
    assert registry.handler_for("acme.billing.v1.InvoiceCreated") is None


@pytest.mark.asyncio
async def test_registry_dispatches_by_message_type() -> None:
    calls: list[Message] = []

    async def handler(message: Message) -> None:
        calls.append(message)

    registry: HandlerRegistry = FakeRegistry({"acme.billing.v1.InvoiceCreated": handler})
    msg = _make_message()

    found = registry.handler_for(msg.message_type)
    assert found is not None
    await found(msg)
    assert calls == [msg]


def test_unregistered_message_type_failure_reason_constant_is_stable() -> None:
    # Downstream tooling (and Consumer implementations) depend on this exact
    # string; see messagebus.consumer Section 3, case 2.
    assert FAILURE_REASON_UNREGISTERED_MESSAGE_TYPE == "unregistered_message_type"
