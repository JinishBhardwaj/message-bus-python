"""Tests for ``messagebus.rpc``: the generic, provider-agnostic caller-side
``call``/``ErrorResponse`` auto-detection layer and the responder-side
``register_rpc_handler`` auto-translation of a raised exception into an
``ErrorResponse`` reply (Decision E, PY-RPC).

No live broker required, and no aio-pika import anywhere in this file:
every test exercises ``messagebus.rpc`` exclusively against small,
in-memory fakes satisfying ``messagebus.rpc.RPCPublisher``/
``ReplyPublisher`` structurally, plus business-agnostic
``google.protobuf.wrappers_pb2`` well-known types for Req/Resp -- never
``message-bus-contracts-messages`` (A1).
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime

import pytest
from google.protobuf import wrappers_pb2
from google.protobuf.any_pb2 import Any as AnyProto
from messagebus.envelope.v1 import envelope_pb2

from messagebus.consumer import FAILURE_REASON_RPC_TIMEOUT
from messagebus.errors import PoisonMessageError
from messagebus.message import Message
from messagebus.rpc import (
    ERROR_RESPONSE_MESSAGE_TYPE,
    ReplyUndeliverableError,
    RPCError,
    RPCHandlerError,
    RPCTimeoutError,
    UnexpectedReplyTypeError,
    as_rpc_error,
    call,
    register_rpc_handler,
)
from messagebus.typed import Registry

STRING_VALUE_FQN = "google.protobuf.StringValue"
INT32_VALUE_FQN = "google.protobuf.Int32Value"
REPLY_TO = "reply.amq-gen-1234"


def _envelope(
    message_type: str,
    payload: AnyProto,
    *,
    correlation_id: str = "",
    reply_to: str = "",
) -> Message:
    return Message(
        id="018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21",
        message_type=message_type,
        payload=payload,
        created_at=datetime.now(UTC),
        correlation_id=correlation_id,
        reply_to=reply_to,
    )


type _Packable = wrappers_pb2.StringValue | wrappers_pb2.Int32Value | envelope_pb2.ErrorResponse


def _packed(msg: _Packable) -> AnyProto:
    payload = AnyProto()
    payload.Pack(msg)
    return payload


class FakeRPCPublisher:
    """Satisfies ``messagebus.rpc.RPCPublisher`` (Publisher + ReplyTransport)
    structurally: an in-memory stand-in for
    ``messagebus.rabbitmq.RabbitMQPublisher`` used only to drive/observe
    ``call()``'s own logic, with no broker involved. A test "delivers" a
    reply by calling ``resolve`` directly, exactly mirroring what
    ``messagebus.rabbitmq.reply.RabbitMQReplyTransport._on_reply`` does
    internally against a real shared consumer.
    """

    def __init__(self, *, publish_error: Exception | None = None) -> None:
        self.published: list[tuple[str, Message]] = []
        self.registered: list[str] = []
        self.released: list[str] = []
        self._pending: dict[str, asyncio.Future[Message]] = {}
        self._publish_error = publish_error

    async def publish(self, routing_key: str, message: Message) -> None:
        if self._publish_error is not None:
            raise self._publish_error
        self.published.append((routing_key, message))

    async def close(self) -> None:
        pass

    async def reply_destination(self) -> str:
        return REPLY_TO

    async def register_reply(self, correlation_id: str) -> asyncio.Future[Message]:
        self.registered.append(correlation_id)
        future: asyncio.Future[Message] = asyncio.get_running_loop().create_future()
        self._pending[correlation_id] = future
        return future

    def release_reply(self, correlation_id: str) -> None:
        self.released.append(correlation_id)
        self._pending.pop(correlation_id, None)

    def resolve(self, correlation_id: str, reply: Message) -> None:
        """Simulate the shared reply-consumer delivering ``reply`` for
        ``correlation_id`` -- silently a no-op for an unknown/already
        resolved/released correlation_id, exactly mirroring
        ``RabbitMQReplyTransport._on_reply``'s own "abandoned call can
        never stall the shared consumer" guarantee."""
        future = self._pending.get(correlation_id)
        if future is None or future.done():
            return
        future.set_result(reply)

    def pending_correlation_ids(self) -> set[str]:
        return set(self._pending)


class FakeReplyPublisher:
    """Satisfies ``messagebus.rpc.ReplyPublisher`` structurally: records
    every reply a ``_RPCHandlerAdapter`` sends, or raises on demand to
    exercise ``ReplyUndeliverableError``."""

    def __init__(self, *, fail: Exception | None = None) -> None:
        self.replies: list[tuple[str, Message]] = []
        self._fail = fail

    async def publish_reply(self, destination: str, message: Message) -> None:
        if self._fail is not None:
            raise self._fail
        self.replies.append((destination, message))


class TestCallSuccess:
    @pytest.mark.asyncio
    async def test_publishes_request_with_reply_to_and_correlation_id(self) -> None:
        publisher = FakeRPCPublisher()

        async def _deliver() -> None:
            await asyncio.sleep(0)
            [(_, req)] = publisher.published
            publisher.resolve(
                req.correlation_id,
                _envelope(
                    STRING_VALUE_FQN,
                    _packed(wrappers_pb2.StringValue(value="pong")),
                    correlation_id=req.correlation_id,
                ),
            )

        task = asyncio.ensure_future(_deliver())
        resp = await call(
            publisher, "rpc.echo", wrappers_pb2.StringValue(value="ping"), wrappers_pb2.StringValue
        )
        await task

        assert resp.value == "pong"
        assert len(publisher.published) == 1
        destination, req = publisher.published[0]
        assert destination == "rpc.echo"
        assert req.reply_to == REPLY_TO
        assert req.correlation_id
        assert req.message_type == STRING_VALUE_FQN

    @pytest.mark.asyncio
    async def test_correlation_id_disambiguates_concurrent_calls(self) -> None:
        publisher = FakeRPCPublisher()

        async def _resolve_all_once_both_are_in_flight() -> None:
            # Yield until both concurrent calls have registered + published,
            # then resolve each by its OWN correlation_id (reversed order,
            # to prove resolution is keyed by correlation_id, not by
            # registration/publish order).
            while len(publisher.published) < 2:
                await asyncio.sleep(0)
            for _, req in reversed(publisher.published):
                incoming = wrappers_pb2.Int32Value()
                req.payload.Unpack(incoming)
                publisher.resolve(
                    req.correlation_id,
                    _envelope(
                        INT32_VALUE_FQN,
                        _packed(wrappers_pb2.Int32Value(value=incoming.value * 10)),
                        correlation_id=req.correlation_id,
                    ),
                )

        resolver = asyncio.ensure_future(_resolve_all_once_both_are_in_flight())
        first, second = await asyncio.gather(
            call(
                publisher, "rpc.double", wrappers_pb2.Int32Value(value=1), wrappers_pb2.Int32Value
            ),
            call(
                publisher, "rpc.double", wrappers_pb2.Int32Value(value=2), wrappers_pb2.Int32Value
            ),
        )
        await resolver

        assert {first.value, second.value} == {10, 20}
        # Every registered slot was released -- no leaked pending futures.
        assert publisher.pending_correlation_ids() == set()

    @pytest.mark.asyncio
    async def test_releases_slot_after_successful_reply(self) -> None:
        publisher = FakeRPCPublisher()

        async def _deliver() -> None:
            await asyncio.sleep(0)
            [(_, req)] = publisher.published
            publisher.resolve(
                req.correlation_id,
                _envelope(
                    STRING_VALUE_FQN,
                    _packed(wrappers_pb2.StringValue(value="pong")),
                    correlation_id=req.correlation_id,
                ),
            )

        task = asyncio.ensure_future(_deliver())
        await call(
            publisher, "rpc.echo", wrappers_pb2.StringValue(value="ping"), wrappers_pb2.StringValue
        )
        await task

        assert publisher.registered == publisher.released
        assert publisher.pending_correlation_ids() == set()


class TestCallErrorResponse:
    @pytest.mark.asyncio
    async def test_error_response_type_url_raises_rpc_error(self) -> None:
        publisher = FakeRPCPublisher()

        async def _deliver() -> None:
            await asyncio.sleep(0)
            [(_, req)] = publisher.published
            error_response = envelope_pb2.ErrorResponse(
                code="not_found", message="no such widget", details="widget_id=42"
            )
            publisher.resolve(
                req.correlation_id,
                _envelope(
                    ERROR_RESPONSE_MESSAGE_TYPE,
                    _packed(error_response),
                    correlation_id=req.correlation_id,
                ),
            )

        task = asyncio.ensure_future(_deliver())
        with pytest.raises(RPCError) as exc_info:
            await call(
                publisher,
                "rpc.get_widget",
                wrappers_pb2.StringValue(value="42"),
                wrappers_pb2.StringValue,
            )
        await task

        assert exc_info.value.error_response.code == "not_found"
        assert exc_info.value.error_response.message == "no such widget"
        assert exc_info.value.error_response.details == "widget_id=42"
        # The slot is still released even on the ErrorResponse path.
        assert publisher.pending_correlation_ids() == set()

    @pytest.mark.asyncio
    async def test_unrelated_reply_type_raises_unexpected_reply_type_error(self) -> None:
        publisher = FakeRPCPublisher()

        async def _deliver() -> None:
            await asyncio.sleep(0)
            [(_, req)] = publisher.published
            publisher.resolve(
                req.correlation_id,
                _envelope(
                    INT32_VALUE_FQN,
                    _packed(wrappers_pb2.Int32Value(value=1)),
                    correlation_id=req.correlation_id,
                ),
            )

        task = asyncio.ensure_future(_deliver())
        with pytest.raises(UnexpectedReplyTypeError):
            await call(
                publisher,
                "rpc.echo",
                wrappers_pb2.StringValue(value="ping"),
                wrappers_pb2.StringValue,
            )
        await task


class TestCallTimeout:
    @pytest.mark.asyncio
    async def test_asyncio_timeout_raises_rpc_timeout_error(self) -> None:
        publisher = FakeRPCPublisher()  # never resolved

        with pytest.raises(RPCTimeoutError) as exc_info:
            async with asyncio.timeout(0.01):
                await call(
                    publisher,
                    "rpc.echo",
                    wrappers_pb2.StringValue(value="ping"),
                    wrappers_pb2.StringValue,
                )

        assert exc_info.value.failure_reason == FAILURE_REASON_RPC_TIMEOUT == "rpc_timeout"
        assert exc_info.value.destination == "rpc.echo"
        # The abandoned slot was released, never left pending.
        assert publisher.pending_correlation_ids() == set()

    @pytest.mark.asyncio
    async def test_abandoned_reply_after_timeout_does_not_raise(self) -> None:
        """A reply that arrives AFTER the caller has already timed out and
        released its slot must be silently dropped -- never resolve a
        stale/no-longer-awaited future, and never raise back into
        whatever delivered it (the shared reply-consumer, in the real
        adapter)."""
        publisher = FakeRPCPublisher()

        with pytest.raises(RPCTimeoutError):
            async with asyncio.timeout(0.01):
                await call(
                    publisher,
                    "rpc.echo",
                    wrappers_pb2.StringValue(value="ping"),
                    wrappers_pb2.StringValue,
                )

        [(_, req)] = publisher.published
        # Must not raise, even though the slot is gone.
        publisher.resolve(
            req.correlation_id,
            _envelope(
                STRING_VALUE_FQN,
                _packed(wrappers_pb2.StringValue(value="too late")),
                correlation_id=req.correlation_id,
            ),
        )


class TestCallPublishFailure:
    @pytest.mark.asyncio
    async def test_propagates_publish_error_and_releases_slot(self) -> None:
        boom = RuntimeError("broker unavailable")
        publisher = FakeRPCPublisher(publish_error=boom)

        with pytest.raises(RuntimeError, match="broker unavailable"):
            await call(
                publisher,
                "rpc.echo",
                wrappers_pb2.StringValue(value="ping"),
                wrappers_pb2.StringValue,
            )

        assert publisher.registered == publisher.released
        assert publisher.pending_correlation_ids() == set()


class TestAsRPCError:
    def test_returns_none_for_unrelated_exception(self) -> None:
        assert as_rpc_error(ValueError("boom")) is None

    def test_returns_none_for_none(self) -> None:
        assert as_rpc_error(None) is None

    def test_extracts_from_direct_rpc_error(self) -> None:
        error_response = envelope_pb2.ErrorResponse(code="internal", message="oops")
        exc = RPCError(error_response)
        assert as_rpc_error(exc) is error_response

    def test_walks_cause_chain(self) -> None:
        error_response = envelope_pb2.ErrorResponse(code="internal", message="oops")
        original = RPCError(error_response)
        try:
            try:
                raise original
            except RPCError as caught:
                raise RuntimeError("wrapped") from caught
        except RuntimeError as wrapper:
            found = as_rpc_error(wrapper)

        assert found is error_response


class TestRegisterRPCHandlerSuccess:
    @pytest.mark.asyncio
    async def test_success_publishes_reply_with_correlation_id(self) -> None:
        registry = Registry()
        reply_publisher = FakeReplyPublisher()

        async def handler(req: wrappers_pb2.StringValue) -> wrappers_pb2.Int32Value:
            return wrappers_pb2.Int32Value(value=len(req.value))

        register_rpc_handler(registry, wrappers_pb2.StringValue, handler, reply_publisher)
        adapter = registry.handler_for(STRING_VALUE_FQN)
        assert adapter is not None

        request = _envelope(
            STRING_VALUE_FQN,
            _packed(wrappers_pb2.StringValue(value="hello")),
            correlation_id="corr-1",
            reply_to="reply.q",
        )
        await adapter(request)

        assert len(reply_publisher.replies) == 1
        destination, reply = reply_publisher.replies[0]
        assert destination == "reply.q"
        assert reply.correlation_id == "corr-1"
        assert reply.message_type == INT32_VALUE_FQN

        decoded = wrappers_pb2.Int32Value()
        assert reply.payload.Unpack(decoded)
        assert decoded.value == 5

    @pytest.mark.asyncio
    async def test_no_reply_to_sends_no_reply_on_success(self) -> None:
        registry = Registry()
        reply_publisher = FakeReplyPublisher()

        async def handler(req: wrappers_pb2.StringValue) -> wrappers_pb2.Int32Value:
            return wrappers_pb2.Int32Value(value=1)

        register_rpc_handler(registry, wrappers_pb2.StringValue, handler, reply_publisher)
        adapter = registry.handler_for(STRING_VALUE_FQN)
        assert adapter is not None

        request = _envelope(STRING_VALUE_FQN, _packed(wrappers_pb2.StringValue(value="x")))
        await adapter(request)

        assert reply_publisher.replies == []


class TestRegisterRPCHandlerExceptionTranslation:
    @pytest.mark.asyncio
    async def test_bare_exception_auto_translates_to_error_response(self) -> None:
        registry = Registry()
        reply_publisher = FakeReplyPublisher()

        async def handler(req: wrappers_pb2.StringValue) -> wrappers_pb2.Int32Value:
            raise ValueError("bad input")

        register_rpc_handler(registry, wrappers_pb2.StringValue, handler, reply_publisher)
        adapter = registry.handler_for(STRING_VALUE_FQN)
        assert adapter is not None

        request = _envelope(
            STRING_VALUE_FQN,
            _packed(wrappers_pb2.StringValue(value="x")),
            correlation_id="corr-2",
            reply_to="reply.q",
        )
        await adapter(request)

        [(destination, reply)] = reply_publisher.replies
        assert destination == "reply.q"
        assert reply.correlation_id == "corr-2"
        assert reply.message_type == ERROR_RESPONSE_MESSAGE_TYPE

        error_response = envelope_pb2.ErrorResponse()
        assert reply.payload.Unpack(error_response)
        assert error_response.code == "ValueError"
        assert error_response.message == "bad input"
        assert error_response.details == ""

    @pytest.mark.asyncio
    async def test_rpc_handler_error_customizes_code_and_details(self) -> None:
        registry = Registry()
        reply_publisher = FakeReplyPublisher()

        async def handler(req: wrappers_pb2.StringValue) -> wrappers_pb2.Int32Value:
            raise RPCHandlerError("not_found", "no such widget", details="widget_id=42")

        register_rpc_handler(registry, wrappers_pb2.StringValue, handler, reply_publisher)
        adapter = registry.handler_for(STRING_VALUE_FQN)
        assert adapter is not None

        request = _envelope(
            STRING_VALUE_FQN,
            _packed(wrappers_pb2.StringValue(value="x")),
            correlation_id="corr-3",
            reply_to="reply.q",
        )
        await adapter(request)

        [(_, reply)] = reply_publisher.replies
        error_response = envelope_pb2.ErrorResponse()
        assert reply.payload.Unpack(error_response)
        assert error_response.code == "not_found"
        assert error_response.message == "no such widget"
        assert error_response.details == "widget_id=42"

    @pytest.mark.asyncio
    async def test_no_reply_to_reraises_exception_instead_of_translating(self) -> None:
        registry = Registry()
        reply_publisher = FakeReplyPublisher()

        async def handler(req: wrappers_pb2.StringValue) -> wrappers_pb2.Int32Value:
            raise ValueError("bad input")

        register_rpc_handler(registry, wrappers_pb2.StringValue, handler, reply_publisher)
        adapter = registry.handler_for(STRING_VALUE_FQN)
        assert adapter is not None

        request = _envelope(STRING_VALUE_FQN, _packed(wrappers_pb2.StringValue(value="x")))

        with pytest.raises(ValueError, match="bad input"):
            await adapter(request)
        assert reply_publisher.replies == []

    @pytest.mark.asyncio
    async def test_reply_publish_failure_raises_reply_undeliverable_error(self) -> None:
        registry = Registry()
        boom = RuntimeError("broker unavailable")
        reply_publisher = FakeReplyPublisher(fail=boom)

        async def handler(req: wrappers_pb2.StringValue) -> wrappers_pb2.Int32Value:
            return wrappers_pb2.Int32Value(value=1)

        register_rpc_handler(registry, wrappers_pb2.StringValue, handler, reply_publisher)
        adapter = registry.handler_for(STRING_VALUE_FQN)
        assert adapter is not None

        request = _envelope(
            STRING_VALUE_FQN,
            _packed(wrappers_pb2.StringValue(value="x")),
            correlation_id="corr-4",
            reply_to="reply.q",
        )

        with pytest.raises(ReplyUndeliverableError) as exc_info:
            await adapter(request)

        assert exc_info.value.destination == "reply.q"
        assert exc_info.value.correlation_id == "corr-4"
        assert exc_info.value.__cause__ is boom


class TestRegisterRPCHandlerPayloadDecodeError:
    @pytest.mark.asyncio
    async def test_payload_mismatch_raises_poison_message_error_and_never_replies(self) -> None:
        registry = Registry()
        reply_publisher = FakeReplyPublisher()
        called = False

        async def handler(req: wrappers_pb2.StringValue) -> wrappers_pb2.Int32Value:
            nonlocal called
            called = True
            return wrappers_pb2.Int32Value(value=1)

        register_rpc_handler(registry, wrappers_pb2.StringValue, handler, reply_publisher)
        adapter = registry.handler_for(STRING_VALUE_FQN)
        assert adapter is not None

        mismatched = _envelope(
            STRING_VALUE_FQN,
            _packed(wrappers_pb2.Int32Value(value=42)),
            correlation_id="corr-5",
            reply_to="reply.q",
        )

        with pytest.raises(PoisonMessageError) as exc_info:
            await adapter(mismatched)

        assert exc_info.value.reason == "payload_decode_error"
        assert called is False
        assert reply_publisher.replies == []
