"""Tests for messagebus.rabbitmq.connection.RabbitMQConnection.

No live broker required: ``aio_pika.connect_robust`` is monkeypatched with a
fake robust connection double that records calls.
"""

from __future__ import annotations

from typing import Any

import aio_pika
import pytest

from messagebus.rabbitmq.connection import RabbitMQConnection
from messagebus.rabbitmq.errors import ClosedError
from messagebus.rabbitmq.topology import DLX_EXCHANGE, MAIN_EXCHANGE, MAIN_EXCHANGE_TYPE


class FakeChannel:
    def __init__(self) -> None:
        self.is_closed = False
        self.declared: list[tuple[str, Any, bool]] = []
        self.close_calls = 0

    async def declare_exchange(
        self, name: str, exchange_type: Any, *, durable: bool = False
    ) -> object:
        self.declared.append((name, exchange_type, durable))
        return object()

    async def close(self) -> None:
        self.close_calls += 1
        self.is_closed = True


class FakeCallbackCollection:
    def __init__(self) -> None:
        self.callbacks: list[Any] = []

    def add(self, callback: Any, weak: bool = False) -> None:
        self.callbacks.append(callback)


class FakeRobustConnection:
    def __init__(self) -> None:
        self.is_closed = False
        self.reconnect_callbacks = FakeCallbackCollection()
        self.channels: list[FakeChannel] = []
        self.close_calls = 0

    async def channel(self, *, publisher_confirms: bool = True) -> FakeChannel:
        ch = FakeChannel()
        self.channels.append(ch)
        return ch

    async def close(self) -> None:
        self.close_calls += 1
        self.is_closed = True


@pytest.fixture
def fake_connect_robust(monkeypatch: pytest.MonkeyPatch) -> Any:
    fake_conn = FakeRobustConnection()
    calls: list[str] = []

    async def _fake(url: str, *, reconnect_interval: float = 5.0) -> FakeRobustConnection:
        calls.append(url)
        return fake_conn

    monkeypatch.setattr(aio_pika, "connect_robust", _fake)
    fake_conn.dial_calls = calls  # type: ignore[attr-defined]
    return fake_conn


@pytest.mark.asyncio
async def test_connect_declares_fixed_exchanges(fake_connect_robust: FakeRobustConnection) -> None:
    connection = RabbitMQConnection("amqp://guest:guest@localhost/")
    await connection.connect()

    assert await connection.is_connected() is True
    bootstrap_channel = fake_connect_robust.channels[0]
    assert bootstrap_channel.declared == [
        (MAIN_EXCHANGE, MAIN_EXCHANGE_TYPE, True),
        (DLX_EXCHANGE, MAIN_EXCHANGE_TYPE, True),
    ]
    # The bootstrap channel used purely to declare fixed exchanges is closed
    # again immediately -- long-lived channels are Publisher's/Consumer's
    # responsibility, not Connection's.
    assert bootstrap_channel.close_calls == 1


@pytest.mark.asyncio
async def test_connect_is_idempotent(fake_connect_robust: FakeRobustConnection) -> None:
    connection = RabbitMQConnection("amqp://guest:guest@localhost/")
    await connection.connect()
    await connection.connect()

    assert fake_connect_robust.dial_calls == ["amqp://guest:guest@localhost/"]  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_close_is_idempotent(fake_connect_robust: FakeRobustConnection) -> None:
    connection = RabbitMQConnection("amqp://guest:guest@localhost/")
    await connection.connect()
    await connection.close()
    await connection.close()

    assert await connection.is_connected() is False
    assert fake_connect_robust.close_calls == 1


@pytest.mark.asyncio
async def test_channel_raises_closed_error_after_close(
    fake_connect_robust: FakeRobustConnection,
) -> None:
    connection = RabbitMQConnection("amqp://guest:guest@localhost/")
    await connection.connect()
    await connection.close()

    with pytest.raises(ClosedError):
        await connection.channel()


@pytest.mark.asyncio
async def test_channel_connects_automatically_if_never_connected(
    fake_connect_robust: FakeRobustConnection,
) -> None:
    connection = RabbitMQConnection("amqp://guest:guest@localhost/")

    channel = await connection.channel()

    assert channel is not None
    assert await connection.is_connected() is True


@pytest.mark.asyncio
async def test_reconnect_callback_redeclares_fixed_exchanges(
    fake_connect_robust: FakeRobustConnection,
) -> None:
    connection = RabbitMQConnection("amqp://guest:guest@localhost/")
    await connection.connect()

    assert len(fake_connect_robust.reconnect_callbacks.callbacks) == 1
    on_reconnect = fake_connect_robust.reconnect_callbacks.callbacks[0]
    await on_reconnect(fake_connect_robust)

    # One bootstrap channel from connect(), one more from the simulated
    # reconnect callback, each declaring both fixed exchanges again.
    assert len(fake_connect_robust.channels) == 2
    assert fake_connect_robust.channels[1].declared == [
        (MAIN_EXCHANGE, MAIN_EXCHANGE_TYPE, True),
        (DLX_EXCHANGE, MAIN_EXCHANGE_TYPE, True),
    ]
