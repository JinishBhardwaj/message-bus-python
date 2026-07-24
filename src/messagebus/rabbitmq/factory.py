"""DI-friendly constructors: RabbitMQ ``Config`` in, core-protocol instances
out.

This module is intentionally scoped to the RabbitMQ adapter only -- it is
NOT the config-driven, multi-provider registry/factory that ``bus/factory.go``
implies is coming later on the Go side (and which will have its own Python
equivalent as a separate, later task). It exists purely so callers can wire
up this adapter's ``RabbitMQConnection``/``RabbitMQPublisher``/
``RabbitMQConsumer`` from a single ``Config`` without reaching into this
package's internals or caring about aio-pika at all, exactly the way the Go
adapter's ``NewConnection``/``NewPublisher``/``NewConsumer`` constructors do.
"""

from __future__ import annotations

from messagebus.rabbitmq.config import Config
from messagebus.rabbitmq.connection import RabbitMQConnection
from messagebus.rabbitmq.consumer import RabbitMQConsumer
from messagebus.rabbitmq.publisher import RabbitMQPublisher


async def create_connection(config: Config) -> RabbitMQConnection:
    """Build and connect a ``RabbitMQConnection`` from ``config``.

    Equivalent to ``NewConnection`` + ``Connect`` on the Go side.
    """
    resolved = config.with_defaults()
    reconnect_delay = resolved.reconnect_delay
    assert reconnect_delay is not None
    connection = RabbitMQConnection(
        resolved.url, reconnect_interval=reconnect_delay.total_seconds()
    )
    await connection.connect()
    return connection


def create_publisher(connection: RabbitMQConnection, config: Config) -> RabbitMQPublisher:
    """Build a ``RabbitMQPublisher`` over an already-connected
    ``connection``, configured by ``config`` (specifically
    ``config.retry_ttls``, needed for this publisher's publish-time
    auto-declare -- see ``messagebus.rabbitmq.publisher``). Equivalent to
    the Go side's ``NewPublisher``."""
    return RabbitMQPublisher(connection, config)


def create_consumer(connection: RabbitMQConnection, config: Config) -> RabbitMQConsumer:
    """Build a ``RabbitMQConsumer`` over an already-connected ``connection``,
    configured by ``config`` (specifically ``config.retry_ttls`` and
    ``config.prefetch``). Equivalent to the Go side's ``NewConsumer``."""
    return RabbitMQConsumer(connection, config)


__all__ = ["create_connection", "create_consumer", "create_publisher"]
