"""Wires the ``"rabbitmq"`` provider into ``messagebus.factory``'s generic,
provider-agnostic registry.

Mirrors the Go adapter's ``bus/rabbitmq/register.go``: this module knows how
to turn a plain ``options`` mapping into this adapter's own ``Config`` and
an unconnected ``RabbitMQConnection``/``RabbitMQPublisher``/
``RabbitMQConsumer`` triple, and is the ONE place (alongside its Go
counterpart) that has to agree on the option-key spelling documented below.

--------------------------------------------------------------------------
Registration mechanism: explicit call, not an import-time side effect
--------------------------------------------------------------------------

The Go adapter self-registers in an ``init()`` function: merely
blank-importing ``bus/rabbitmq`` is enough for ``bus/factory.New`` to
resolve ``"rabbitmq"``, because in Go that import has no cost beyond
linking the package in.

This module deliberately does NOT do the equivalent (e.g. calling
``register()`` at module scope, or having
``messagebus/rabbitmq/__init__.py`` do so automatically) for one
Python-specific reason: ``messagebus.rabbitmq``'s package ``__init__``
already performs non-trivial work on import -- it eagerly imports every
``aio-pika``-backed submodule so that this package's own PY-2
direct-construction API (``Config``, ``create_connection``, ``create_
publisher``, ``create_consumer``, etc.) is available without a second
import step. Making that same, already-consequential import *also* silently
mutate ``messagebus.factory``'s shared, process-wide registry would be a
surprising, hard-to-audit side effect -- especially since nothing else in
this codebase's Python side follows a database/sql-style "blank-import for
side effect" convention (that idiom is far more a Go/stdlib-driver
convention than a Python one; PEP 20's "explicit is better than implicit"
is the more natural fit here).

Instead, a composition root that wants ``"rabbitmq"`` available through
``messagebus.factory.create_message_bus`` must call
``messagebus.rabbitmq.register()`` once (this function is re-exported at
the package's top level for exactly that call site). This keeps "is
rabbitmq wired into the generic factory" a visible, intentional decision,
and keeps tests trivially isolated: a test can construct its own
``messagebus.factory.Registry()`` and pass it to ``register(registry=...)``
instead of touching the shared default registry at all.

--------------------------------------------------------------------------
Recognized option keys
--------------------------------------------------------------------------

``options`` follows the key-naming convention documented on
``messagebus.factory.ProviderConfig``: lowercase snake_case keys,
plain-data values (as produced by decoding a JSON/YAML document into a
``dict``). Unrecognized keys are ignored rather than erroring, so a single
shared config document may carry keys meant for other providers alongside
this one. These four keys are BYTE-IDENTICAL, key for key, to the Go
adapter's ``bus/rabbitmq/register.go``:

    url                 (str, REQUIRED)      -- see Config.url. e.g.
                        "amqp://guest:guest@localhost:5672/".
    retry_ttls_ms       (list of int/float, optional) -- an ORDERED list of
                        per-stage TTLs, in milliseconds (index 0 == stage
                        1's TTL, etc.); see Config.retry_ttls. Absent or
                        empty uses DEFAULT_RETRY_STAGE_TTLS. Cycle-2
                        rebuild: was the single scalar ``retry_ttl_ms`` in
                        cycle 1 (now retired -- the tiered-retry topology
                        needs one TTL per stage, not one TTL total).
    reconnect_delay_ms  (int/float, optional) -- milliseconds; see
                        Config.reconnect_delay. Absent or non-positive uses
                        DEFAULT_RECONNECT_DELAY.
    prefetch            (int/float, optional) -- see Config.prefetch.
                        Absent or non-positive uses DEFAULT_PREFETCH.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import timedelta
from typing import Any

from messagebus.connection import Connection
from messagebus.consumer import Consumer
from messagebus.factory import Registry, default_registry
from messagebus.publisher import Publisher
from messagebus.rabbitmq.config import Config
from messagebus.rabbitmq.connection import RabbitMQConnection
from messagebus.rabbitmq.consumer import RabbitMQConsumer
from messagebus.rabbitmq.publisher import RabbitMQPublisher

PROVIDER_NAME = "rabbitmq"
"""This adapter's registry key: the exact string a
``messagebus.factory.ProviderConfig.provider`` value must equal to select
this adapter via ``messagebus.factory.create_message_bus``. Byte-identical
to the Go adapter's ``rabbitmq.ProviderName``."""


def register(*, registry: Registry | None = None) -> None:
    """Register this adapter's ``build`` function under ``PROVIDER_NAME``.

    Registers against ``messagebus.factory.default_registry`` (the shared,
    process-wide registry ``messagebus.factory.create_message_bus`` reads
    from) unless an explicit ``registry`` is supplied -- tests typically
    pass their own ``messagebus.factory.Registry()`` here to stay isolated
    from other tests' registrations.
    """
    target = registry if registry is not None else default_registry
    target.register(PROVIDER_NAME, build)


def build(options: Mapping[str, Any]) -> tuple[Connection, Publisher, Consumer]:
    """``messagebus.factory.Builder`` for this provider: interprets the
    opaque ``options`` mapping into a ``Config`` and constructs an
    unconnected ``RabbitMQConnection``/``RabbitMQPublisher``/
    ``RabbitMQConsumer`` triple.

    Performs no I/O itself (never dials) -- the caller of
    ``messagebus.factory.create_message_bus`` remains responsible for
    ``await``-ing ``connection.connect()``, exactly as a caller of this
    package's own ``create_connection`` would be. Mirrors the Go adapter's
    ``build`` in ``bus/rabbitmq/register.go``.
    """
    config = _config_from_options(options).with_defaults()
    reconnect_delay = config.reconnect_delay
    assert reconnect_delay is not None  # with_defaults() guarantees this
    connection = RabbitMQConnection(config.url, reconnect_interval=reconnect_delay.total_seconds())
    publisher = RabbitMQPublisher(connection, config)
    consumer = RabbitMQConsumer(connection, config)
    return connection, publisher, consumer


def _config_from_options(options: Mapping[str, Any]) -> Config:
    """Convert the opaque ``options`` mapping documented on this module's
    docstring into a ``Config``, or raise a descriptive ``ValueError``
    (never a bare ``KeyError``/``TypeError``) if a present key has the
    wrong type, or the required ``"url"`` key is missing.

    Mirrors the Go adapter's ``configFromOptions``.
    """
    raw_url = options.get("url")
    if raw_url is None:
        raise ValueError('messagebus.rabbitmq: factory options: "url" is required')
    if not isinstance(raw_url, str) or not raw_url:
        raise ValueError(
            f'messagebus.rabbitmq: factory options: "url" must be a non-empty '
            f"string, got {raw_url!r}"
        )

    return Config(
        url=raw_url,
        retry_ttls=_option_millis_list(options, "retry_ttls_ms"),
        reconnect_delay=_option_millis(options, "reconnect_delay_ms"),
        prefetch=_option_int(options, "prefetch"),
    )


def _option_millis(options: Mapping[str, Any], key: str) -> timedelta | None:
    """Read ``options[key]`` as a millisecond count and return it as a
    ``timedelta``. Returns ``None`` if ``key`` is absent from ``options``
    at all."""
    if key not in options:
        return None
    return timedelta(milliseconds=_to_number(options[key], key))


def _option_millis_list(options: Mapping[str, Any], key: str) -> tuple[timedelta, ...] | None:
    """Read ``options[key]`` as an ORDERED list of millisecond counts and
    return it as a tuple of ``timedelta``. Returns ``None`` if ``key`` is
    absent from ``options`` at all (``Config.with_defaults()`` then falls
    back to ``DEFAULT_RETRY_STAGE_TTLS``)."""
    if key not in options:
        return None
    raw = options[key]
    if not isinstance(raw, list | tuple):
        raise ValueError(
            f'messagebus.rabbitmq: factory options: "{key}" must be a list of numbers, '
            f"got {type(raw).__name__}"
        )
    return tuple(timedelta(milliseconds=_to_number(value, key)) for value in raw)


def _option_int(options: Mapping[str, Any], key: str) -> int | None:
    """Read ``options[key]`` as an integer. Returns ``None`` if ``key`` is
    absent from ``options`` at all."""
    if key not in options:
        return None
    return int(_to_number(options[key], key))


def _to_number(value: Any, key: str) -> float:
    """Accept the numeric types a decoded JSON/YAML document (or hand-built
    dict) commonly holds -- ``int`` and ``float`` -- and raise a
    descriptive ``ValueError`` for anything else, including ``bool`` (a
    ``bool`` is technically an ``int`` subclass in Python, but is never a
    valid millisecond/prefetch count)."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError(
            f'messagebus.rabbitmq: factory options: "{key}" must be a number, '
            f"got {type(value).__name__}"
        )
    return value


__all__ = ["PROVIDER_NAME", "build", "register"]
