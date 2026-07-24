"""The registry seam: the interface ``messagebus.consumer.Consumer.consume``
uses to dispatch a decoded ``Message`` to the right application ``Handler``,
keyed by the wire envelope's ``message_type`` field (the payload's bare,
fully-qualified proto message name -- see ``messagebus.message.Message``).

--------------------------------------------------------------------------
Scope of this module (PY-CORE-REBUILD) vs. the follow-on PY-REGISTRY task
--------------------------------------------------------------------------

This module establishes ONLY the seam/shape a multi-queue, registry-driven
``Consumer.consume`` needs at the core level: a minimal, structural
``HandlerRegistry`` protocol that can answer "is there a ``Handler``
registered for this ``message_type``, and if so, what is it?" It
deliberately does NOT provide:

* A typed registration API (e.g. ``register(SomeMessageClass, handler)``
  that infers ``message_type`` from a concrete protobuf message class).
* Any isinstance-validated / ``Any``-unpacking dispatch internals -- i.e.
  turning ``Message.payload`` (an opaque ``google.protobuf.Any``) into a
  concrete, typed business message before a handler ever sees it.
* A typed ``publish`` helper that infers ``message_type``/``payload`` from
  a concrete outgoing business message.

All of the above are the explicit responsibility of the follow-on
PY-REGISTRY task, layered on top of ``HandlerRegistry`` without changing its
shape: a concrete typed registry implementation built in that task need
only satisfy this module's ``HandlerRegistry`` protocol (structurally, via
``typing.Protocol``) to be usable by any ``Consumer`` implementation,
including the RabbitMQ adapter, with zero changes to this seam.

A ``Handler`` in the interim (this task) receives the ``Message`` exactly
as decoded by ``messagebus.codec.decode`` -- ``payload`` still an opaque
``google.protobuf.Any`` -- and is responsible for unpacking it itself if it
needs to. This is a deliberately thin, honest seam: it is not pretending to
offer typed dispatch a task later than this one actually builds.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Protocol, runtime_checkable

from messagebus.message import Message

Handler = Callable[[Message], Awaitable[None]]
"""A single-message callback. See ``messagebus.consumer`` for its full
ack/nack/reject/retry/poison-message contract."""


@runtime_checkable
class HandlerRegistry(Protocol):
    """Looks up the ``Handler`` registered for a given ``message_type``.

    ``message_type`` is ``Message.message_type``: the bare, fully-qualified
    proto message name of whatever is boxed in ``Message.payload``. Returns
    ``None`` if no handler is registered for it, in which case a
    ``Consumer`` implementation MUST terminally reject the message with
    ``messagebus.consumer.FAILURE_REASON_UNREGISTERED_MESSAGE_TYPE`` without
    ever invoking a handler for it -- see ``messagebus.consumer``'s module
    docstring, Section 3, for the full poison-message contract this
    dispatch failure feeds into.

    Defined as a ``typing.Protocol`` (structural typing) rather than an
    ``abc.ABC``, exactly like ``messagebus.publisher.Publisher`` and
    ``messagebus.consumer.Consumer``: any object -- a plain ``dict``-backed
    lookup, or the fuller typed registry PY-REGISTRY builds -- satisfies
    this protocol simply by having a matching ``handler_for`` shape.
    """

    def handler_for(self, message_type: str) -> Handler | None:
        """Return the ``Handler`` registered for ``message_type``, or
        ``None`` if none is registered."""
        ...


__all__ = ["Handler", "HandlerRegistry"]
