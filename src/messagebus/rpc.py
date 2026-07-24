"""Request/response RPC over reply queues (Decision E, PY-RPC).

This is the generic, provider-agnostic layer built on top of
``messagebus.typed``/``messagebus.registry``/``messagebus.publisher``: the
typed caller-side ``call``, the ``ErrorResponse`` auto-detection/auto-raise
it performs on the reply, and the responder-side auto-translation of a
raised handler exception into an ``ErrorResponse`` reply
(``register_rpc_handler``). Like every other core module, this depends only
on the ``messagebus.envelope.v1`` contracts distribution plus ``protobuf``
itself -- NEVER on ``pika``/``aio-pika`` (A1) -- and works for ANY Req/Resp
proto message types the caller supplies, not just business types this
codebase happens to know about (see this module's own tests, which exercise
it exclusively against business-agnostic well-known types).

--------------------------------------------------------------------------
The seam this module hands to an adapter (SPLIT: core vs. adapter)
--------------------------------------------------------------------------

The actual reply-queue plumbing -- Decision E's "ONE exclusive, auto-delete
reply queue per CONNECTION, reused across all ``call()``s; correlation_id
disambiguates; each in-flight call gets its own reply slot that a single
shared reply-consumer resolves by correlation_id; an abandoned/timed-out
call must not stall the shared consumer" -- is entirely an ADAPTER concern.
This module knows nothing about aio-pika, exclusive queues, or exchanges;
it only knows two small structural (``typing.Protocol``) seams an adapter's
``Publisher`` must additionally satisfy:

* ``ReplyTransport`` -- the CALLER side: ``reply_destination`` (where to
  tell the responder to send its reply), ``register_reply``/
  ``release_reply`` (reserve/release a slot for one ``correlation_id``).
  ``call`` below is written entirely against this seam.
* ``ReplyPublisher`` -- the RESPONDER side: ``publish_reply``, a publish
  operation that MUST NOT perform any per-destination topology auto-declare
  (the destination is always an already-existing, caller-owned reply queue
  the responder does not own and must never attempt to redeclare).
  ``register_rpc_handler``'s generated adapter is written entirely against
  this seam.

See ``messagebus.rabbitmq.reply.RabbitMQReplyTransport`` and
``messagebus.rabbitmq.publisher.RabbitMQPublisher.publish_reply`` for the
one concrete implementation this codebase ships of each.

--------------------------------------------------------------------------
Timeout (Decision E: purely caller-driven, no library default)
--------------------------------------------------------------------------

``call`` itself accepts no timeout parameter and applies no default: a
caller bounds how long it is willing to wait entirely with its own
``async with asyncio.timeout(...):`` around the call (or by cancelling the
enclosing task some other way). Internally, ``call`` awaits the correlated
reply and, if that await is ever cancelled (by an enclosing
``asyncio.timeout`` firing, OR by any other caller-driven cancellation of
the surrounding task), converts the resulting ``asyncio.CancelledError``
into ``RPCTimeoutError`` -- carrying
``failure_reason == messagebus.consumer.FAILURE_REASON_RPC_TIMEOUT`` --
before it propagates, rather than letting a bare ``CancelledError``/
``TimeoutError`` reach the caller. This does not interfere with
``asyncio.timeout``'s own bookkeeping (its context manager still correctly
"uncancels" the task on exit regardless of what exception type propagates
through it); it exists purely so every caller observes one consistent,
typed, ``rpc_timeout``-tagged exception for this condition, matching what
``messagebus.consumer``'s vocabulary already documents for it.

--------------------------------------------------------------------------
ErrorResponse detection (Decision E: purely by Any type_url)
--------------------------------------------------------------------------

``call`` never asks the responder for an explicit "was this an error" flag:
it detects an error reply purely from whether the correlated reply's
``Any`` payload's type_url identifies it as
``messagebus.envelope.v1.ErrorResponse`` (``reply.payload.Is(ErrorResponse.
DESCRIPTOR)``) -- the ENVELOPE artifact's own type, never a business type.
If so, it unpacks that ``ErrorResponse`` and raises ``RPCError`` carrying
it, verbatim. Otherwise it unpacks the reply into the caller's own
``response_class``. There is NO manual ``ErrorResponse`` branching in a
``call`` caller's own code either way -- see ``as_rpc_error`` for how a
caller that wants to inspect a caught ``RPCError``'s ``ErrorResponse``
(e.g. to branch on ``code``) does so.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Protocol, runtime_checkable
from uuid import uuid4

from google.protobuf.any_pb2 import Any as AnyProto
from google.protobuf.message import Message as ProtoMessage

from messagebus.consumer import FAILURE_REASON_RPC_TIMEOUT
from messagebus.envelope.v1 import envelope_pb2
from messagebus.errors import PoisonMessageError
from messagebus.message import Message
from messagebus.publisher import Publisher
from messagebus.typed import Registry

ERROR_RESPONSE_MESSAGE_TYPE = envelope_pb2.ErrorResponse.DESCRIPTOR.full_name
"""``messagebus.envelope.v1.ErrorResponse``'s own fully-qualified proto
name -- the ``Message.message_type``/``Any`` type_url an auto-translated
error reply always carries. Exposed so a test (or another module) never
needs to hardcode the string literal."""


@runtime_checkable
class ReplyTransport(Protocol):
    """The CALLER-side capability an adapter's ``Publisher`` must
    additionally provide to support ``call``: Decision E's reply-queue
    scheme, reduced to exactly the three operations ``call`` needs. Zero
    broker dependency lives here -- see
    ``messagebus.rabbitmq.reply.RabbitMQReplyTransport`` for this
    codebase's one implementation.
    """

    async def reply_destination(self) -> str:
        """Return the destination (routing key / topic / subject) this
        transport's shared reply queue is reachable at -- the value
        ``call`` stamps onto the outgoing request's ``Message.reply_to``.
        Lazily establishes that queue on first call, idempotently, and
        returns the same value on every subsequent call for the lifetime
        of the underlying connection."""
        ...

    async def register_reply(self, correlation_id: str) -> asyncio.Future[Message]:
        """Reserve a reply slot for ``correlation_id`` and return an
        ``asyncio.Future`` that the transport's own shared reply-consumer
        will resolve with the correlated reply ``Message`` once it
        arrives. MUST be called -- and its returned ``Future`` fully
        registered -- BEFORE the corresponding request is published, so a
        reply that arrives unusually fast can never race ahead of slot
        registration."""
        ...

    def release_reply(self, correlation_id: str) -> None:
        """Release the reply slot reserved by ``register_reply``, if any.
        Idempotent -- safe to call for a slot that was already resolved,
        already released, or never registered at all. Deliberately
        SYNCHRONOUS (never awaited): ``call`` calls this unconditionally
        from a ``finally`` block covering every exit path (success,
        publish failure, and caller-driven timeout/cancellation alike),
        and a plain, non-blocking call is what guarantees that cleanup can
        never itself hang or be re-cancelled out from under a caller that
        is already unwinding. This -- together with the shared
        reply-consumer's own obligation to never block resolving a slot no
        one is awaiting any more (see ``ReplyTransport.register_reply`` and
        the concrete adapter) -- is the "abandoned/timed-out call must not
        stall the shared consumer" guarantee Decision E requires."""
        ...


@runtime_checkable
class RPCPublisher(Publisher, ReplyTransport, Protocol):
    """The combined capability ``call`` requires of its ``publisher``
    argument: ordinary publish (``messagebus.publisher.Publisher``) plus
    the caller-side reply-transport seam (``ReplyTransport``) above. Any
    adapter ``Publisher`` that additionally satisfies ``ReplyTransport`` --
    structurally, no inheritance required -- satisfies this Protocol and
    can be passed to ``call`` directly (e.g.
    ``messagebus.rabbitmq.RabbitMQPublisher``)."""


@runtime_checkable
class ReplyPublisher(Protocol):
    """The RESPONDER-side capability ``register_rpc_handler``'s generated
    adapter requires of the ``Publisher`` it is given, to send an RPC
    reply. See ``messagebus.rabbitmq.publisher.RabbitMQPublisher.
    publish_reply`` for why this must be a distinct operation from
    ordinary ``publish`` on that adapter specifically: the destination is
    always a caller's already-declared reply queue, which a responder must
    never attempt to (re)declare under its own, different topology
    conventions."""

    async def publish_reply(self, destination: str, message: Message) -> None:
        """Publish ``message`` to ``destination`` (a caller's
        ``reply_destination()`` value) with NO per-destination topology
        auto-declare."""
        ...


class RPCError(Exception):
    """Raised by ``call`` when the correlated reply's ``Any`` payload's
    type_url identifies it as ``messagebus.envelope.v1.ErrorResponse``
    rather than the caller's expected response type -- i.e. the RPC
    handler on the responder side raised (see ``register_rpc_handler``)
    instead of returning a response value. Carries that ``ErrorResponse``
    verbatim (``code``/``message``/``details``), already unpacked -- never
    as a raw ``Any``. See ``as_rpc_error`` for the helper that recovers it
    from an arbitrary caught exception (mirrors ``messagebus.factory.
    is_unknown_provider``'s ``__cause__``/``__context__``-walking shape).
    """

    def __init__(self, error_response: envelope_pb2.ErrorResponse) -> None:
        self.error_response = error_response
        super().__init__(
            f"messagebus: rpc call failed with ErrorResponse "
            f"(code={error_response.code!r}): {error_response.message}"
        )


class RPCTimeoutError(Exception):
    """Raised by ``call`` when the awaited reply never arrived before the
    CALLER's own timeout/cancellation fired. See this module's docstring,
    "Timeout" section, for the full rationale. Carries
    ``failure_reason == messagebus.consumer.FAILURE_REASON_RPC_TIMEOUT`` --
    the SAME stable, machine-readable vocabulary value ``messagebus.
    consumer`` documents for exactly this case -- so callers/observability
    tooling get one consistent classification string whether they are
    looking at this exception or a broker-side hop."""

    failure_reason = FAILURE_REASON_RPC_TIMEOUT

    def __init__(self, destination: str, correlation_id: str) -> None:
        self.destination = destination
        self.correlation_id = correlation_id
        super().__init__(
            f"messagebus: rpc call to {destination!r} timed out waiting for a "
            f"reply (correlation_id={correlation_id!r})"
        )


class UnexpectedReplyTypeError(Exception):
    """Raised by ``call`` when a correlated reply's ``Any`` payload is
    neither the caller's expected response type NOR
    ``messagebus.envelope.v1.ErrorResponse`` -- a schema mismatch between
    caller and responder, or a responder that replied with an unrelated
    message entirely. Distinct from ``RPCError``, which is reserved for a
    responder-side handler's OWN, deliberate ``ErrorResponse`` reply."""

    def __init__(self, expected: str, actual_type_url: str) -> None:
        self.expected = expected
        self.actual_type_url = actual_type_url
        super().__init__(
            f"messagebus: rpc reply payload (type_url={actual_type_url!r}) is "
            f"neither {expected!r} nor {ERROR_RESPONSE_MESSAGE_TYPE!r}"
        )


class ReplyUndeliverableError(Exception):
    """Raised by a ``register_rpc_handler``-registered handler's generated
    adapter when publishing its reply (a success value OR an
    auto-translated ``ErrorResponse`` alike) fails. Deliberately NOT a
    ``PoisonMessageError``: per ``messagebus.consumer``'s vocabulary,
    ``reply_undeliverable`` is a non-terminal, in-flight hop reason (the
    publish attempt may well succeed on a subsequent delivery attempt), so
    this is an ORDINARY exception -- it escalates through the exact same
    retry/dead-letter-stage machinery as any other transient ``Handler``
    failure."""

    def __init__(self, destination: str, correlation_id: str, cause: BaseException) -> None:
        self.destination = destination
        self.correlation_id = correlation_id
        super().__init__(
            f"messagebus: could not publish rpc reply to {destination!r} "
            f"(correlation_id={correlation_id!r}): {cause}"
        )


class RPCHandlerError(Exception):
    """Optional exception an RPC handler MAY raise instead of any other
    exception type, to control exactly what ``code``/``details`` land on
    the auto-translated ``ErrorResponse`` reply (``message`` is always this
    exception's own ``str()``) -- mirrors ``messagebus.errors.
    PoisonMessageError``'s ``reason`` parameter. Raising any OTHER
    exception type from an RPC handler still auto-translates into a reply
    (see ``_exception_to_error_response_payload``, which falls back to
    ``type(exc).__name__`` as ``code``); app code is never REQUIRED to
    import or raise this to get correct RPC error-reply behavior, and
    never builds an ``ErrorResponse`` protobuf message by hand either way.
    """

    def __init__(self, code: str, message: str, details: str = "") -> None:
        self.code = code
        self.details = details
        super().__init__(message)


def as_rpc_error(exc: BaseException | None) -> envelope_pb2.ErrorResponse | None:
    """Report whether ``exc`` is (or wraps, via ``__cause__``/
    ``__context__``) an ``RPCError``, returning its ``ErrorResponse`` if
    so, or ``None`` otherwise. Mirrors ``messagebus.factory.
    is_unknown_provider``'s exact shape (this codebase's established
    "as_x"/"is_x" helper convention for walking a caught exception's
    chain)."""
    seen: set[int] = set()
    current = exc
    while current is not None and id(current) not in seen:
        if isinstance(current, RPCError):
            return current.error_response
        seen.add(id(current))
        current = current.__cause__ or current.__context__
    return None


# --------------------------------------------------------------------------
# Caller side: call()
# --------------------------------------------------------------------------


async def call[ReqT: ProtoMessage, RespT: ProtoMessage](
    publisher: RPCPublisher,
    destination: str,
    req: ReqT,
    response_class: type[RespT],
) -> RespT:
    """Publish ``req`` to ``destination`` as an RPC request and await its
    correlated reply, returning the reply unpacked into ``response_class``.

    Builds a fresh envelope ``Message`` wrapping ``req`` (Any-packed,
    ``message_type`` from ``req.DESCRIPTOR.full_name``, a fresh canonical
    ``id``, ``created_at`` = now UTC) with ``reply_to`` set to
    ``publisher.reply_destination()`` and a fresh ``correlation_id``, then:

    1. Reserves a reply slot for that ``correlation_id`` (``publisher.
       register_reply``) BEFORE publishing, so a fast reply can never race
       ahead of slot registration.
    2. Publishes the request.
    3. Awaits the reply slot.
    4. Releases the slot unconditionally (``finally``), regardless of how
       this call exits.

    If the reply's ``Any`` payload's type_url identifies it as
    ``messagebus.envelope.v1.ErrorResponse``, raises ``RPCError`` carrying
    it -- this is the ONLY branch on the reply's shape either this function
    or its caller ever needs; there is no manual ``ErrorResponse`` checking
    in the happy path. If the reply's payload is neither ``response_class``
    nor ``ErrorResponse``, raises ``UnexpectedReplyTypeError``. If the
    reply never arrives before the caller's own ``asyncio.timeout(...)`` /
    cancellation fires, raises ``RPCTimeoutError`` -- see this module's
    docstring, "Timeout" section. Any other exception ``publisher.publish``
    itself raises propagates unchanged (the slot is still released).
    """
    correlation_id = str(uuid4())
    reply_to = await publisher.reply_destination()
    future = await publisher.register_reply(correlation_id)
    try:
        payload = AnyProto()
        payload.Pack(req)
        message = Message(
            id=str(uuid4()),
            message_type=req.DESCRIPTOR.full_name,
            payload=payload,
            created_at=datetime.now(UTC),
            reply_to=reply_to,
            correlation_id=correlation_id,
        )
        await publisher.publish(destination, message)

        try:
            reply = await future
        except asyncio.CancelledError:
            raise RPCTimeoutError(destination, correlation_id) from None
    finally:
        publisher.release_reply(correlation_id)

    return _unpack_reply(reply, response_class)


def _unpack_reply[RespT: ProtoMessage](reply: Message, response_class: type[RespT]) -> RespT:
    if reply.payload.Is(envelope_pb2.ErrorResponse.DESCRIPTOR):
        error_response = envelope_pb2.ErrorResponse()
        reply.payload.Unpack(error_response)
        raise RPCError(error_response)

    response = response_class()
    if not reply.payload.Unpack(response):
        raise UnexpectedReplyTypeError(
            expected=response_class.DESCRIPTOR.full_name,
            actual_type_url=reply.payload.type_url,
        )
    return response


# --------------------------------------------------------------------------
# Responder side: register_rpc_handler()
# --------------------------------------------------------------------------

type RPCHandler[ReqT: ProtoMessage, RespT: ProtoMessage] = Callable[[ReqT], Awaitable[RespT]]
"""An RPC handler: receives an already-unpacked, concrete ``ReqT`` and
returns a concrete ``RespT`` (or raises) -- as opposed to ``messagebus.
typed.TypedHandler``, which returns nothing. See ``register_rpc_handler``/
``_RPCHandlerAdapter`` for how a raised exception is auto-translated into
an ``ErrorResponse`` reply, and how a returned ``RespT`` is packed into a
success reply -- application code never does either by hand."""


class _RPCHandlerAdapter[ReqT: ProtoMessage, RespT: ProtoMessage]:
    """Adapts one ``RPCHandler[ReqT, RespT]`` into the untyped
    ``messagebus.registry.Handler`` seam, exactly like ``messagebus.typed.
    _TypedHandlerAdapter`` for the request-unpacking half, PLUS the reply
    side: after the wrapped handler returns or raises, publishes a reply to
    the incoming ``Message.reply_to`` under the SAME ``correlation_id``.

    A payload-unpack failure (``message.payload`` does not actually hold a
    ``ReqT``) is NOT auto-translated into an error reply: it raises
    ``PoisonMessageError("payload_decode_error", ...)``, mirroring
    ``_TypedHandlerAdapter`` exactly (terminal poison, the wrapped handler
    never invoked, RPC translation never reached) -- a caller of ``call``
    in that scenario simply observes ``RPCTimeoutError`` rather than a
    structured ``ErrorResponse``, since the request never reached a point
    where a well-typed ``ReqT`` existed to inform any specific error
    content.

    If ``message.reply_to`` is empty (a non-RPC caller published straight
    to an RPC-registered handler), this behaves exactly like
    ``_TypedHandlerAdapter``: a returned value is silently discarded (there
    is nowhere to send it), and a raised exception simply propagates for
    ordinary ack/nack/reject handling -- no reply is ever attempted.
    """

    def __init__(
        self,
        message_class: type[ReqT],
        handler: RPCHandler[ReqT, RespT],
        publisher: ReplyPublisher,
    ) -> None:
        self._message_class = message_class
        self._handler = handler
        self._publisher = publisher

    async def __call__(self, message: Message) -> None:
        target = self._message_class()
        if not message.payload.Unpack(target):
            full_name = self._message_class.DESCRIPTOR.full_name
            raise PoisonMessageError(
                "payload_decode_error",
                f"could not unpack payload (type_url={message.payload.type_url!r}) "
                f"into {full_name!r}",
            )

        try:
            response = await self._handler(target)
        except Exception as exc:  # noqa: BLE001 -- any handler exception auto-translates
            if not message.reply_to:
                raise
            await self._send_reply(
                message,
                _exception_to_error_response_payload(exc),
                ERROR_RESPONSE_MESSAGE_TYPE,
            )
            return

        if not message.reply_to:
            return
        payload = AnyProto()
        payload.Pack(response)
        await self._send_reply(message, payload, response.DESCRIPTOR.full_name)

    async def _send_reply(self, message: Message, payload: AnyProto, message_type: str) -> None:
        reply = Message(
            id=str(uuid4()),
            message_type=message_type,
            payload=payload,
            created_at=datetime.now(UTC),
            correlation_id=message.correlation_id,
        )
        try:
            await self._publisher.publish_reply(message.reply_to, reply)
        except Exception as exc:
            raise ReplyUndeliverableError(message.reply_to, message.correlation_id, exc) from exc


def _exception_to_error_response_payload(exc: BaseException) -> AnyProto:
    """Translate a raised handler exception into an ``Any``-packed
    ``ErrorResponse`` -- the ONE place application exceptions are ever
    turned into this envelope-artifact type. See ``RPCHandlerError`` for
    how a handler can control ``code``/``details`` precisely; any other
    exception type falls back to ``code = type(exc).__name__``,
    ``details = ""``."""
    error_response = envelope_pb2.ErrorResponse()
    if isinstance(exc, RPCHandlerError):
        error_response.code = exc.code
        error_response.details = exc.details
    else:
        error_response.code = type(exc).__name__
    error_response.message = str(exc)
    payload = AnyProto()
    payload.Pack(error_response)
    return payload


def register_rpc_handler[ReqT: ProtoMessage, RespT: ProtoMessage](
    registry: Registry,
    message_class: type[ReqT],
    handler: RPCHandler[ReqT, RespT],
    publisher: ReplyPublisher,
) -> None:
    """Register ``handler`` -- an RPC handler returning (or raising)
    instead of returning nothing -- to process every delivered envelope
    ``Message`` whose ``message_type`` equals ``message_class``'s FQN,
    exactly like ``messagebus.typed.register``, but additionally
    publishing a reply (success value OR auto-translated ``ErrorResponse``)
    to the incoming message's ``reply_to``, under its own ``correlation_id``,
    via ``publisher`` -- see ``_RPCHandlerAdapter`` for the full contract.

    Raises ``HandlerAlreadyRegisteredError`` (via ``Registry.
    register_handler``, unchanged) if a handler -- typed, RPC, or
    untyped -- is already registered under ``message_class``'s FQN.
    """
    message_type = message_class.DESCRIPTOR.full_name
    adapter = _RPCHandlerAdapter(message_class, handler, publisher)
    registry.register_handler(message_type, adapter)


__all__ = [
    "ERROR_RESPONSE_MESSAGE_TYPE",
    "RPCError",
    "RPCHandler",
    "RPCHandlerError",
    "RPCPublisher",
    "RPCTimeoutError",
    "ReplyPublisher",
    "ReplyTransport",
    "ReplyUndeliverableError",
    "UnexpectedReplyTypeError",
    "as_rpc_error",
    "call",
    "register_rpc_handler",
]
