"""Tests for ``messagebus.typed``: typed handler-registration (``register``)
and typed publish (``publish``), layered on top of the untyped
``HandlerRegistry``/``Handler`` seam (``messagebus.registry``).

No live broker required, and deliberately exercised exclusively against
business-agnostic ``google.protobuf.wrappers_pb2`` well-known types
(``StringValue``/``Int32Value``) -- never
``message-bus-contracts-messages`` -- mirroring the Go side's
``bus/typed_test.go`` A1 fix: this module (and this whole package) has zero
dependency on any concrete business message type.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from google.protobuf import wrappers_pb2
from google.protobuf.any_pb2 import Any as AnyProto

from messagebus.errors import PoisonMessageError
from messagebus.message import Message
from messagebus.typed import HandlerAlreadyRegisteredError, Registry, publish, register

STRING_VALUE_FQN = "google.protobuf.StringValue"
INT32_VALUE_FQN = "google.protobuf.Int32Value"

MESSAGE_ID = "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21"


class FakePublisher:
    """Minimal in-memory ``Publisher`` used only to capture the exact
    envelope ``Message`` a ``publish`` call builds, so tests can assert its
    shape without any broker."""

    def __init__(self, *, error: Exception | None = None) -> None:
        self.destination: str | None = None
        self.captured: Message | None = None
        self.closed = False
        self._error = error

    async def publish(self, routing_key: str, message: Message) -> None:
        if self._error is not None:
            raise self._error
        self.destination = routing_key
        self.captured = message

    async def close(self) -> None:
        self.closed = True


def _envelope(message_type: str, payload: AnyProto) -> Message:
    return Message(
        id=MESSAGE_ID,
        message_type=message_type,
        payload=payload,
        created_at=datetime.now(UTC),
    )


class TestRegister:
    def test_derives_correct_fqn_for_a_proto_class(self) -> None:
        registry = Registry()

        async def handler(msg: wrappers_pb2.StringValue) -> None:
            pass

        register(registry, wrappers_pb2.StringValue, handler)

        assert registry.handler_for(STRING_VALUE_FQN) is not None

    def test_unregistered_message_type_yields_none(self) -> None:
        registry = Registry()
        assert registry.handler_for(STRING_VALUE_FQN) is None

    def test_duplicate_fqn_registration_raises_seam_error(self) -> None:
        registry = Registry()

        async def handler(msg: wrappers_pb2.StringValue) -> None:
            pass

        register(registry, wrappers_pb2.StringValue, handler)

        with pytest.raises(HandlerAlreadyRegisteredError):
            register(registry, wrappers_pb2.StringValue, handler)


class TestTypedHandlerAdapter:
    @pytest.mark.asyncio
    async def test_unpacks_any_and_invokes_the_typed_handler(self) -> None:
        registry = Registry()
        received: list[wrappers_pb2.StringValue] = []

        async def handler(msg: wrappers_pb2.StringValue) -> None:
            received.append(msg)

        register(registry, wrappers_pb2.StringValue, handler)

        payload = AnyProto()
        payload.Pack(wrappers_pb2.StringValue(value="hello"))

        adapter = registry.handler_for(STRING_VALUE_FQN)
        assert adapter is not None

        await adapter(_envelope(STRING_VALUE_FQN, payload))

        assert len(received) == 1
        assert received[0].value == "hello"

    @pytest.mark.asyncio
    async def test_raises_payload_decode_error_on_type_mismatch(self) -> None:
        registry = Registry()
        called = False

        async def handler(msg: wrappers_pb2.StringValue) -> None:
            nonlocal called
            called = True

        register(registry, wrappers_pb2.StringValue, handler)

        # The Any holds an Int32Value, not a StringValue: a schema mismatch
        # between producer and consumer, or corrupt bytes inside Any.
        mismatched = AnyProto()
        mismatched.Pack(wrappers_pb2.Int32Value(value=42))

        adapter = registry.handler_for(STRING_VALUE_FQN)
        assert adapter is not None

        with pytest.raises(PoisonMessageError) as exc_info:
            await adapter(_envelope(STRING_VALUE_FQN, mismatched))

        assert exc_info.value.reason == "payload_decode_error"
        assert called is False

    @pytest.mark.asyncio
    async def test_raises_payload_decode_error_on_absent_payload(self) -> None:
        registry = Registry()

        async def handler(msg: wrappers_pb2.StringValue) -> None:
            pass

        register(registry, wrappers_pb2.StringValue, handler)

        adapter = registry.handler_for(STRING_VALUE_FQN)
        assert adapter is not None

        with pytest.raises(PoisonMessageError) as exc_info:
            await adapter(_envelope(STRING_VALUE_FQN, AnyProto()))

        assert exc_info.value.reason == "payload_decode_error"


class TestPublish:
    @pytest.mark.asyncio
    async def test_round_trips(self) -> None:
        pub = FakePublisher()
        msg = wrappers_pb2.StringValue(value="ping")

        before = datetime.now(UTC)
        await publish(pub, "orders.created", msg)
        after = datetime.now(UTC)

        assert pub.destination == "orders.created"
        assert pub.captured is not None

        captured = pub.captured
        assert captured.message_type == STRING_VALUE_FQN
        assert before <= captured.created_at <= after

        decoded = wrappers_pb2.StringValue()
        assert captured.payload.Unpack(decoded)
        assert decoded.value == "ping"

    @pytest.mark.asyncio
    async def test_id_is_a_fresh_canonical_uuid_each_call(self) -> None:
        import uuid

        pub = FakePublisher()

        await publish(pub, "orders.created", wrappers_pb2.StringValue(value="a"))
        assert pub.captured is not None
        first_id = pub.captured.id

        await publish(pub, "orders.created", wrappers_pb2.StringValue(value="b"))
        assert pub.captured is not None
        second_id = pub.captured.id

        # Canonical (str(uuid.UUID(...)) round-trips unchanged) and never
        # reused between calls, never derived from the payload's own
        # identity.
        for value in (first_id, second_id):
            assert str(uuid.UUID(value)) == value
        assert first_id != second_id

    @pytest.mark.asyncio
    async def test_derives_fqn_from_message_class_agreeing_with_register(self) -> None:
        registry = Registry()
        received: list[wrappers_pb2.Int32Value] = []

        async def handler(msg: wrappers_pb2.Int32Value) -> None:
            received.append(msg)

        register(registry, wrappers_pb2.Int32Value, handler)

        pub = FakePublisher()
        await publish(pub, "numbers.created", wrappers_pb2.Int32Value(value=7))
        assert pub.captured is not None

        adapter = registry.handler_for(pub.captured.message_type)
        assert adapter is not None
        await adapter(pub.captured)

        assert len(received) == 1
        assert received[0].value == 7

    @pytest.mark.asyncio
    async def test_propagates_publisher_error(self) -> None:
        boom = RuntimeError("broker unavailable")
        pub = FakePublisher(error=boom)

        with pytest.raises(RuntimeError, match="broker unavailable"):
            await publish(pub, "orders.created", wrappers_pb2.StringValue(value="ping"))
