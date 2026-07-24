"""RabbitMQ adapter for the provider-agnostic ``messagebus`` core.

This is the ONLY package in this codebase permitted to import ``aio_pika``
(or know any RabbitMQ-specific concept: exchanges, routing keys, channels,
``x-death``, dead-letter arguments); every type it exports implements a
``messagebus.*`` protocol (``messagebus.connection.Connection``,
``messagebus.publisher.Publisher``, ``messagebus.consumer.Consumer``) and
nothing it exports leaks an ``aio_pika`` type into a core signature.

``aio_pika`` is an optional dependency of this project (the
``messagebus[rabbitmq]`` extra), never a core runtime dependency -- see
``pyproject.toml``.

See ``messagebus.rabbitmq.topology`` for the canonical, exhaustive
specification of the RabbitMQ wire topology this adapter declares and
depends on, written so a second, independent language binding (the Go
adapter, ``bus/rabbitmq`` in ``message-bus-golang``) can interoperate
against the same broker.

See ``messagebus.rabbitmq.register`` for how this package wires itself
into ``messagebus.factory``'s generic, provider-agnostic registry (call
``messagebus.rabbitmq.register()`` once at your composition root), and for
why that is an explicit call rather than an import-time side effect.
"""

from __future__ import annotations

# Presence probe: every submodule below this point (config -> topology,
# connection, consumer, publisher, and this package's own factory/register)
# imports aio_pika, directly or transitively. Rather than letting whichever
# submodule happens to import first raise a bare
# "ModuleNotFoundError: No module named 'aio_pika'" from several frames
# deep, fail fast, here, with one clear, typed, actionable error.
try:
    import aio_pika as _aio_pika_presence_probe  # noqa: F401
except ImportError as _aio_pika_import_error:
    from messagebus.rabbitmq.errors import RabbitMQExtraNotInstalledError

    raise RabbitMQExtraNotInstalledError() from _aio_pika_import_error

from messagebus.rabbitmq.config import (
    DEFAULT_PREFETCH,
    DEFAULT_RECONNECT_DELAY,
    Config,
)
from messagebus.rabbitmq.connection import RabbitMQConnection
from messagebus.rabbitmq.consumer import RabbitMQConsumer
from messagebus.rabbitmq.errors import (
    ClosedError,
    NotConnectedError,
    RabbitMQExtraNotInstalledError,
)
from messagebus.rabbitmq.factory import create_connection, create_consumer, create_publisher
from messagebus.rabbitmq.publisher import RabbitMQPublisher
from messagebus.rabbitmq.register import PROVIDER_NAME, register
from messagebus.rabbitmq.topology import (
    DEFAULT_RETRY_STAGE_TTLS,
    DLX_EXCHANGE,
    DLX_EXCHANGE_TYPE,
    HEADER_FAILURE_REASON,
    MAIN_EXCHANGE,
    MAIN_EXCHANGE_TYPE,
    PARKING_QUEUE_SUFFIX,
    RETRY_QUEUE_SUFFIX,
    declare_source_topology,
    parking_queue_name,
    parking_routing_key,
    parse_retry_stage,
    retry_stage_queue_name,
    retry_stage_routing_key,
)

__all__ = [
    "DEFAULT_PREFETCH",
    "DEFAULT_RECONNECT_DELAY",
    "DEFAULT_RETRY_STAGE_TTLS",
    "DLX_EXCHANGE",
    "DLX_EXCHANGE_TYPE",
    "HEADER_FAILURE_REASON",
    "MAIN_EXCHANGE",
    "MAIN_EXCHANGE_TYPE",
    "PARKING_QUEUE_SUFFIX",
    "PROVIDER_NAME",
    "RETRY_QUEUE_SUFFIX",
    "ClosedError",
    "Config",
    "NotConnectedError",
    "RabbitMQConnection",
    "RabbitMQConsumer",
    "RabbitMQExtraNotInstalledError",
    "RabbitMQPublisher",
    "create_connection",
    "create_consumer",
    "create_publisher",
    "declare_source_topology",
    "parking_queue_name",
    "parking_routing_key",
    "parse_retry_stage",
    "register",
    "retry_stage_queue_name",
    "retry_stage_routing_key",
]
