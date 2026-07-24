"""Generic, provider-agnostic entry point for constructing a
``Connection``/``Publisher``/``Consumer`` triple from a small config value,
without the caller ever naming a concrete provider type (DIP): callers
depend on this module and on ``messagebus.connection.Connection`` /
``messagebus.publisher.Publisher`` / ``messagebus.consumer.Consumer``,
never on ``messagebus.rabbitmq.RabbitMQConnection`` or any other adapter's
concrete type.

Mirrors the Go side's ``bus/factory`` package (``ProviderConfig``,
``Builder``, ``Registry``, ``Register``/``New``, ``UnknownProviderError``/
``IsUnknownProvider``) field-for-field in spirit; only the surface syntax is
Pythonic (``ProviderConfig`` is a frozen dataclass rather than a struct,
``create_message_bus`` rather than a bare ``New``, exceptions rather than an
``(..., error)`` return tuple).

--------------------------------------------------------------------------
Open/Closed: how a second provider gets added
--------------------------------------------------------------------------

This module knows exactly one thing about "which providers exist": the
contents of a ``Registry``'s ``_builders`` dict, populated entirely by calls
to ``register``/``Registry.register``. There is deliberately no
if/elif chain over provider name anywhere in this file, and this file never
imports a provider adapter package (e.g. ``messagebus.rabbitmq``) -- doing
so would also create an import cycle, since every provider adapter imports
*this* module to register itself, never the other way around (see
``messagebus.rabbitmq.register`` for the RabbitMQ side of that).

Concretely: adding a second provider (e.g. a hypothetical "kafka" adapter)
requires writing exactly one new adapter package that calls this module's
``register`` (from its own import-time side effect or from an explicit
``some_adapter.register()`` call -- see ``messagebus.rabbitmq.register``'s
docstring for the tradeoff and which style this codebase picked for
RabbitMQ). That is the ENTIRE change. Nothing in this module, ``Registry``,
or ``ProviderConfig`` is ever edited to accommodate a new provider -- this
is what makes the registry pattern Open/Closed (OCP) with respect to new
providers.

--------------------------------------------------------------------------
DIP: what this module returns
--------------------------------------------------------------------------

``create_message_bus``/``Registry.create`` return only the core
``Connection``/``Publisher``/``Consumer`` Protocol abstractions: no concrete
provider type, and no provider-specific package import, ever appears in
this file. A caller that only ever imports ``messagebus`` (this core
package) and ``messagebus.factory`` can construct and use a fully working
bus without ever depending on which broker SDK backs it.

--------------------------------------------------------------------------
Cross-language convention (mirrors the Go side's doc comment verbatim)
--------------------------------------------------------------------------

1. There is exactly one small, stable, lowercase string that names which
   provider to use (``ProviderConfig.provider``). The same string names the
   same provider in every language binding -- e.g. Go's ``bus/rabbitmq`` and
   this package's ``messagebus.rabbitmq`` both register under
   ``"rabbitmq"``, not ``"RabbitMQ"`` or ``"rabbit_mq"``.
2. Everything else -- every provider-specific setting (broker URL, timeouts,
   credentials, ...) -- is passed as a second, opaque value
   (``ProviderConfig.options``) that this generic module NEVER inspects,
   types, or validates itself. Only the ``Builder`` registered under that
   provider name interprets it.
3. Within that opaque value, keys are lowercase snake_case strings and
   values are plain data (``str``, ``bool``, number, or nested
   mapping/sequence) -- i.e. exactly what parsing a JSON or YAML document
   produces, with no provider-specific decoding step, so the same parsed
   config document can be handed to either language's factory unchanged.
   See ``messagebus.rabbitmq.register`` for the exact key set the
   ``"rabbitmq"`` provider recognizes -- byte-identical, key for key, to
   the Go adapter's ``bus/rabbitmq/register.go``.
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

from messagebus.connection import Connection
from messagebus.consumer import Consumer
from messagebus.publisher import Publisher

Builder = Callable[[Mapping[str, Any]], tuple[Connection, Publisher, Consumer]]
"""The constructor signature every provider adapter registers via
``register``/``Registry.register``.

Receives the opaque ``ProviderConfig.options`` mapping for one
``create_message_bus``/``Registry.create`` call and must return a working
``Connection``, ``Publisher``, and ``Consumer`` triple -- ready for the
caller to ``await connection.connect()`` -- or raise a descriptive
exception (never a bare/uninformative one) if ``options`` could not be
interpreted. A ``Builder`` MUST NOT itself perform I/O (dialing,
connecting): exactly like every adapter's own hand-written constructor
(e.g. ``messagebus.rabbitmq.create_connection`` is the I/O-performing
call; a ``Builder`` only constructs values), the caller remains
responsible for connecting.
"""


@dataclass(frozen=True, slots=True)
class ProviderConfig:
    """The provider-agnostic configuration envelope passed to
    ``create_message_bus``/``Registry.create``: a provider name plus that
    provider's own, opaque-to-this-module configuration. This is the one
    shape every caller of this module needs to know, regardless of which
    provider they select.

    Mirrors the Go side's ``bus/factory.ProviderConfig`` struct; see this
    module's docstring for the cross-language convention it embodies.
    """

    provider: str
    options: Mapping[str, Any] = field(default_factory=dict)


class UnknownProviderError(Exception):
    """Raised by ``create_message_bus``/``Registry.create`` when
    ``ProviderConfig.provider`` names no ``Builder`` ever registered.
    Callers MUST be able to rely on receiving this exception type (never a
    ``KeyError`` or any other bare/uninformative exception) for an unknown
    provider name -- see ``is_unknown_provider``.

    Mirrors the Go side's ``*factory.UnknownProviderError``.
    """

    def __init__(self, provider: str) -> None:
        self.provider = provider
        super().__init__(
            f"messagebus.factory: unknown provider {provider!r} (is its "
            "adapter module imported and registered -- e.g. via an "
            "explicit `messagebus.rabbitmq.register()` call, or "
            "equivalent for another provider -- before create_message_bus "
            "was called?)"
        )


def is_unknown_provider(exc: BaseException | None) -> str | None:
    """Report whether ``exc`` is (or wraps, via ``__cause__``/
    ``__context__``) an ``UnknownProviderError``, returning the
    unrecognized provider name if so, or ``None`` otherwise.

    Mirrors the Go side's ``factory.IsUnknownProvider``.
    """
    seen: set[int] = set()
    current = exc
    while current is not None and id(current) not in seen:
        if isinstance(current, UnknownProviderError):
            return current.provider
        seen.add(id(current))
        current = current.__cause__ or current.__context__
    return None


class Registry:
    """A provider-name -> ``Builder`` lookup table. It is the ONE place in
    this module allowed to know that any particular provider name exists --
    and even here, it knows only whatever names have been ``register``-ed
    at runtime, never a fixed, hardcoded list. See this module's docstring
    for the full Open/Closed argument. ``Registry``'s exported surface
    (``create``) returns only ``Connection``/``Publisher``/``Consumer``: no
    concrete provider type, and no provider-specific package import, ever
    appears in this file.

    A ``Registry`` is safe for concurrent use.

    Mirrors the Go side's ``factory.Registry``.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._builders: dict[str, Builder] = {}

    def register(self, provider: str, builder: Builder) -> None:
        """Add ``builder`` under ``provider``, so that a subsequent call to
        ``create`` with that provider name resolves to it.

        Registering the same provider name twice replaces the previous
        registration rather than erroring -- this is deliberately
        permissive so that a test, or a composition root that wants to
        override a provider's default wiring, can substitute a different
        ``Builder`` for a given name without needing a separate mechanism.
        """
        with self._lock:
            self._builders[provider] = builder

    def create(self, config: ProviderConfig) -> tuple[Connection, Publisher, Consumer]:
        """Resolve ``config.provider`` against every ``Builder``
        previously registered on this registry via ``register`` and, if
        found, invoke it with ``config.options``, returning exactly what
        that ``Builder`` returns.

        Raises ``UnknownProviderError`` (never lets a bare ``KeyError``
        leak) if ``config.provider`` names no registered ``Builder``.
        Propagates whatever the ``Builder`` itself raises otherwise.
        """
        with self._lock:
            builder = self._builders.get(config.provider)
        if builder is None:
            raise UnknownProviderError(config.provider)
        return builder(config.options)


default_registry = Registry()
"""The process-wide ``Registry`` that provider adapter packages register
into (see ``messagebus.rabbitmq.register``), and that the module-level
``register``/``create_message_bus`` functions below operate on. A single
shared registry -- rather than requiring every caller to construct and
thread through its own ``Registry`` -- mirrors the Go side's ``factory.
Default``: a caller need only register (or import, for a
self-registering adapter) the provider package(s) it wants available and
then call ``create_message_bus``.

Callers that want isolation from other code's registrations (typically
only tests) should construct their own ``Registry`` via ``Registry()``
instead of relying on this shared instance.
"""


def register(provider: str, builder: Builder) -> None:
    """Register ``builder`` under ``provider`` on ``default_registry``. See
    ``Registry.register``."""
    default_registry.register(provider, builder)


def create_message_bus(config: ProviderConfig) -> tuple[Connection, Publisher, Consumer]:
    """Resolve and build ``config`` against ``default_registry``. See
    ``Registry.create``.

    Returns a ``(Connection, Publisher, Consumer)`` triple -- the core
    abstractions only (DIP) -- ready for the caller to ``await
    connection.connect()``. Raises ``UnknownProviderError`` for an
    unrecognized ``config.provider``, or whatever descriptive exception the
    resolved ``Builder`` itself raises for invalid ``config.options``.
    """
    return default_registry.create(config)


__all__ = [
    "Builder",
    "ProviderConfig",
    "Registry",
    "UnknownProviderError",
    "create_message_bus",
    "default_registry",
    "is_unknown_provider",
    "register",
]
