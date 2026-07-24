"""Connection lifecycle abstraction.

A provider adapter's connection to its broker is a distinct concern from
publishing and consuming: it has its own lifecycle (connect, detect
drops, reconnect, close) that ``Publisher``/``Consumer`` implementations
depend on but should not have to reimplement themselves (SRP). This
module defines that lifecycle as a provider-agnostic contract; concrete
adapters (e.g. an aio-pika-backed RabbitMQ adapter, arriving in PY-2)
implement it and are responsible for making reconnection transparent to
their ``Publisher``/``Consumer`` callers.

Reconnect contract:

* An implementation MUST attempt to transparently re-establish a dropped
  connection (and any broker-side topology it depends on -- exchanges,
  queues, bindings) without requiring the caller to notice, beyond the
  caller's in-flight ``publish``/``consume`` call at the moment of the
  drop possibly failing and needing to be retried by the caller.
* ``is_connected`` reflects a best-effort current state and is inherently
  racy (the connection can drop between the check and the caller's next
  action); it exists for observability/health-check purposes, not for
  compare-and-branch correctness.
* ``close`` is idempotent: closing an already-closed connection MUST NOT
  raise.
* Implementations own their own reconnect policy (backoff, retry limits,
  etc.); this contract only requires that reconnection happen
  transparently, not any particular strategy for doing so.
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable


@runtime_checkable
class Connection(Protocol):
    """Provider-agnostic connection lifecycle.

    Defined as a ``typing.Protocol`` (structural typing) rather than an
    ``abc.ABC`` so that any adapter satisfies it simply by having the
    right async methods, mirroring how a Go type satisfies an interface
    implicitly, with no explicit inheritance/registration required.
    """

    async def connect(self) -> None:
        """Establish the connection. Idempotent if already connected."""
        ...

    async def close(self) -> None:
        """Close the connection. Idempotent if already closed."""
        ...

    async def is_connected(self) -> bool:
        """Best-effort snapshot of current connection state."""
        ...
