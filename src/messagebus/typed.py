"""Typed handler-registration and typed publish, layered on top of the
untyped ``HandlerRegistry``/``Consumer``/``Publisher`` seam
(``messagebus.registry`` / ``messagebus.consumer`` / ``messagebus.publisher``).

--------------------------------------------------------------------------
Relationship to the seam (PY-CORE-REBUILD) -- do not confuse the two
--------------------------------------------------------------------------

``messagebus.registry`` defines ONLY the minimal, structural dispatch seam:
the ``Handler`` alias (``Callable[[Message], Awaitable[None]]``) and the
``HandlerRegistry`` ``Protocol`` (``handler_for(message_type) ->
Handler | None``). It deliberately ships no concrete, mutable registry
implementation and no typed registration/publish API -- see that module's
docstring.

This module is exactly that follow-on layer, and mirrors the Go side's
``bus/typed.go`` (``RegisterHandler[T]``/``Publish[T]``/
``typedHandlerAdapter[T]``) in meaning, Python-idiomatically:

* ``Registry`` -- a concrete, mutable ``message_type -> Handler`` lookup
  table. It satisfies ``messagebus.registry.HandlerRegistry`` structurally
  (via ``handler_for``) and additionally exposes ``register_handler``, the
  untyped mutation primitive ``register`` (below) is built on top of.
  Go's equivalent concrete type (``*bus.HandlerRegistry``, with its own
  ``Register``/``Lookup`` methods) already existed on that side before
  ``bus/typed.go`` was written; this module is where the Python side's
  first concrete implementation of the seam is introduced, since none
  existed yet.
* ``register`` -- registers a ``TypedHandler[T]`` (a callback receiving an
  already-unpacked, concrete protobuf message of type ``T``, rather than
  the raw envelope ``Message``) under the ``message_type`` derived from
  ``T``'s own descriptor (``message_class.DESCRIPTOR.full_name``) -- never
  a caller-supplied string, so a ``register`` call and a ``publish`` call
  for the same ``T`` can never disagree about which FQN corresponds to it.
* ``publish`` -- builds a fresh envelope ``Message`` wrapping a concrete
  ``T`` instance (fresh canonical-UUID ``id``, ``created_at`` = now UTC,
  ``message_type`` derived the same way as ``register``, ``payload`` packed
  as a ``google.protobuf.Any``) and hands it to a ``Publisher``.

Python callers of ``register``/``TypedHandler`` supply ``T`` as an explicit
value -- ``message_class: type[T]`` -- rather than inferring it via Go-style
generic type parameters: unlike Go (where a bare type parameter ``T`` gives
you no way to construct a ``T`` without reflection,  hence
``newProtoMessage``'s ``ProtoReflect().New()`` trick), Python can simply
call ``message_class()`` to construct a fresh instance, so no reflection
helper is needed here.

Nothing in this module reshapes ``messagebus.registry``'s seam -- ``Handler``
and ``HandlerRegistry`` are imported and used completely unchanged.

--------------------------------------------------------------------------
The ``unregistered_message_type`` contract (restated from
``messagebus.consumer``, Section 3 case 2)
--------------------------------------------------------------------------

A delivered ``Message`` whose ``message_type`` has no handler registered in
the ``registry`` a ``Consumer.consume`` call was given (i.e.
``registry.handler_for(message_type) is None``, whether or not any handler
was ever registered via this module's ``register``) is a BOUNDED TERMINAL
POISON outcome: it MUST be rejected immediately, going straight to the
adapter's terminal dead-letter/parking destination with
``dead_letter.failure_reason = messagebus.consumer.
FAILURE_REASON_UNREGISTERED_MESSAGE_TYPE`` ("unregistered_message_type"),
reusing the existing ``max_retries``/DLX/parking machinery -- NEVER an
unbounded native requeue, and NEVER invoking any handler. This module's
``Registry`` and ``register`` only populate *what* ``handler_for`` can
find; the actual miss-rejection is the responsibility of a ``Consumer``
adapter's consume loop (e.g. ``messagebus.rabbitmq.consumer.
RabbitMQConsumer._handle_delivery``, which already implements exactly this
check against whatever ``HandlerRegistry`` it is given -- see that module).

--------------------------------------------------------------------------
A1 (non-negotiable): the runtime stays generic
--------------------------------------------------------------------------

Like the rest of ``messagebus``'s core, this module depends only on the
``messagebus.envelope.v1`` contracts distribution plus ``protobuf`` itself
-- NEVER on ``pika``/``aio-pika``, and NEVER on any concrete business
message type or the ``message-bus-contracts-messages`` distribution. ``T``
(``message_class``/``msg``) is supplied by the caller of ``register``/
``publish``, which is free to live in that business-messages artifact, or
anywhere else; this module never imports it, so the typed layer works for
ANY protobuf message class, not just business types this codebase happens
to know about (see this module's own tests, which exercise it exclusively
against business-agnostic ``google.protobuf.wrappers_pb2`` well-known
types).
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from uuid import uuid4

from google.protobuf.any_pb2 import Any as AnyProto
from google.protobuf.message import Message as ProtoMessage

from messagebus.errors import PoisonMessageError
from messagebus.message import Message
from messagebus.publisher import Publisher
from messagebus.registry import Handler

type TypedHandler[MessageT: ProtoMessage] = Callable[[MessageT], Awaitable[None]]
"""A single-message callback receiving an already-unpacked, concrete
protobuf message of type ``MessageT`` -- as opposed to
``messagebus.registry.Handler``, which receives the raw envelope
``Message`` with its ``payload`` still an opaque ``google.protobuf.Any``.
See ``register``/``_TypedHandlerAdapter`` for how one of these is adapted
into a seam ``Handler``. A PEP 695 generic type alias (this project targets
Python 3.12+, see pyproject.toml's ``requires-python``)."""


class HandlerAlreadyRegisteredError(Exception):
    """Raised by ``Registry.register_handler`` (and therefore by
    ``register``) when ``message_type`` already has a handler registered
    -- typed or untyped. Mirrors the Go side's
    ``bus.ErrHandlerAlreadyRegistered``.
    """

    def __init__(self, message_type: str) -> None:
        self.message_type = message_type
        super().__init__(
            f"messagebus: handler already registered for message type {message_type!r}"
        )


class Registry:
    """A concrete, mutable ``message_type -> Handler`` lookup table: the
    minimal implementation of ``messagebus.registry.HandlerRegistry`` this
    package ships, so ``register``/a ``Consumer.consume`` call have
    something to populate and dispatch through, respectively.

    Satisfies ``messagebus.registry.HandlerRegistry`` structurally, via
    ``handler_for``. ``register_handler`` is this type's own untyped
    mutation method -- ``register`` (this module) is the typed layer built
    on top of it, exactly mirroring how the Go side's ``RegisterHandler[T]``
    is built on top of ``*bus.HandlerRegistry.Register``.

    Registering the same ``message_type`` twice raises
    ``HandlerAlreadyRegisteredError`` rather than silently overwriting the
    previous registration -- deliberately the opposite convention from
    ``messagebus.factory.Registry.register`` (which replaces on purpose):
    a duplicate *provider* registration is often an intentional override in
    a composition root, but a duplicate *message-type handler* registration
    is almost always a programming mistake (two handlers silently racing
    to own the same ``message_type``), so this type fails loudly instead.
    """

    def __init__(self) -> None:
        self._handlers: dict[str, Handler] = {}

    def register_handler(self, message_type: str, handler: Handler) -> None:
        """Add ``handler`` under ``message_type``, raising
        ``HandlerAlreadyRegisteredError`` if one is already registered
        there."""
        if message_type in self._handlers:
            raise HandlerAlreadyRegisteredError(message_type)
        self._handlers[message_type] = handler

    def handler_for(self, message_type: str) -> Handler | None:
        """Return the ``Handler`` registered for ``message_type``, or
        ``None`` if none is registered. See this module's docstring,
        "The ``unregistered_message_type`` contract", for what a
        ``Consumer`` adapter MUST do with a ``None`` result."""
        return self._handlers.get(message_type)


class _TypedHandlerAdapter[MessageT: ProtoMessage]:
    """Adapts one ``TypedHandler[MessageT]`` into the untyped
    ``messagebus.registry.Handler`` seam -- an instance of this class,
    called, satisfies ``Handler``'s ``Callable[[Message], Awaitable[None]]``
    shape. Mirrors the Go side's ``typedHandlerAdapter[T]`` struct plus its
    ``handle`` method.

    Unpacks the incoming envelope ``Message``'s ``payload`` (a
    ``google.protobuf.Any``) into a fresh ``message_class`` instance via
    ``Any.Unpack``, which itself validates the ``Any``'s ``type_url``
    against ``message_class``'s descriptor and returns ``False`` -- without
    raising -- on any mismatch (wrong concrete type, or an absent/empty
    payload). On that failure this raises
    ``messagebus.errors.PoisonMessageError`` with
    ``reason="payload_decode_error"``: a terminal, non-retryable outcome
    (DLX/parking, never another retry cycle) -- the wrapped typed handler
    is NEVER invoked in that case. On success, the wrapped handler receives
    the freshly unpacked, concrete ``message_class`` instance.
    """

    def __init__(self, message_class: type[MessageT], handler: TypedHandler[MessageT]) -> None:
        self._message_class = message_class
        self._handler = handler

    async def __call__(self, message: Message) -> None:
        target = self._message_class()
        if not message.payload.Unpack(target):
            full_name = self._message_class.DESCRIPTOR.full_name
            raise PoisonMessageError(
                "payload_decode_error",
                f"could not unpack payload (type_url={message.payload.type_url!r}) "
                f"into {full_name!r}",
            )
        await self._handler(target)


def register[MessageT: ProtoMessage](
    registry: Registry,
    message_class: type[MessageT],
    handler: TypedHandler[MessageT],
) -> None:
    """Register ``handler`` to process every delivered envelope ``Message``
    whose ``message_type`` equals ``message_class``'s fully-qualified proto
    message name -- derived from ``message_class.DESCRIPTOR.full_name``,
    never supplied by the caller as a hand-typed string, so a ``register``
    call and a ``publish`` call for the same ``message_class`` can never
    disagree about which FQN corresponds to it.

    Builds a ``_TypedHandlerAdapter`` wrapping ``message_class``/``handler``
    and registers it into ``registry`` (this module's ``Registry``) under
    that FQN via ``Registry.register_handler`` -- exactly the mutation this
    ``registry``'s own ``handler_for(message_type)`` lookup
    (``messagebus.registry.HandlerRegistry``) will subsequently see, so any
    ``Consumer`` implementation dispatches to it precisely like any other
    ``Handler``.

    Raises ``HandlerAlreadyRegisteredError`` if a handler -- typed or
    untyped -- is already registered under ``message_class``'s FQN; this
    function does not special-case or wrap that error, it is
    ``Registry.register_handler``'s own duplicate-registration error,
    unchanged.

    See ``_TypedHandlerAdapter`` for what happens when a delivered
    ``Message``'s ``Any`` payload does not actually hold a
    ``message_class`` instance (``failure_reason = "payload_decode_error"``,
    terminal poison, ``handler`` never invoked), and this module's
    docstring / ``messagebus.consumer`` Section 3, case 2, for what happens
    when no handler at all -- typed or untyped -- is registered for a
    delivered ``Message``'s ``message_type`` (``failure_reason =
    "unregistered_message_type"``, assigned by a ``Consumer``
    implementation on a ``registry.handler_for`` miss, never by this
    function).
    """
    message_type = message_class.DESCRIPTOR.full_name
    adapter = _TypedHandlerAdapter(message_class, handler)
    registry.register_handler(message_type, adapter)


async def publish[MessageT: ProtoMessage](
    publisher: Publisher, destination: str, msg: MessageT
) -> None:
    """Build an envelope ``Message`` wrapping ``msg`` and publish it to
    ``destination`` via ``publisher``. Specifically:

    * mints a fresh, canonical-UUID ``Message.id`` -- never any identity of
      ``msg``'s own, since ``msg`` is an application payload with no
      envelope-level message id of its own;
    * sets ``Message.created_at`` to the current time, UTC;
    * sets ``Message.message_type`` to ``msg``'s fully-qualified proto
      message name (``msg.DESCRIPTOR.full_name``) -- the exact same FQN
      ``register`` would register a handler under for ``msg``'s class, so a
      ``publish`` call and a ``register`` call for the same message class
      always agree on ``message_type`` without either side hand-typing a
      string;
    * packs ``msg`` into ``Message.payload`` as a ``google.protobuf.Any``
      (``Any.Pack``);

    then delegates to ``publisher.publish(destination, message)``,
    propagating whatever it raises unchanged -- ``publish`` adds no retry
    or error-translation behavior of its own beyond what
    ``messagebus.publisher.Publisher.publish`` itself documents.
    """
    payload = AnyProto()
    payload.Pack(msg)

    message = Message(
        id=str(uuid4()),
        message_type=msg.DESCRIPTOR.full_name,
        payload=payload,
        created_at=datetime.now(UTC),
    )
    await publisher.publish(destination, message)


__all__ = [
    "HandlerAlreadyRegisteredError",
    "Registry",
    "TypedHandler",
    "publish",
    "register",
]
