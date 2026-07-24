"""Tests for messagebus.rabbitmq.consumer.RabbitMQConsumer's per-delivery
decision logic (``_handle_delivery`` and its terminal-routing/escalation
helpers), including the cycle-2 tiered-retry-stage escalation behavior.

No live broker required: exercises the private delivery-handling methods
directly against fake ``AbstractIncomingMessage``/``AbstractExchange``
doubles that record calls, the same white-box approach the Go side uses in
consumer.go's own package-internal tests.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import Any, cast

import pytest
from google.protobuf.any_pb2 import Any as AnyProto

from messagebus import codec
from messagebus.errors import PoisonMessageError
from messagebus.message import Message
from messagebus.rabbitmq.config import Config
from messagebus.rabbitmq.connection import RabbitMQConnection
from messagebus.rabbitmq.consumer import RabbitMQConsumer
from messagebus.rabbitmq.topology import HEADER_FAILURE_REASON, parking_routing_key
from messagebus.registry import Handler

SOURCE = "orders.created"
MESSAGE_TYPE = "acme.billing.v1.InvoiceCreated"
NUM_STAGES = 3


class FakeDelivery:
    def __init__(
        self,
        body: bytes,
        *,
        headers: dict[str, Any] | None = None,
        content_type: str | None = "application/json",
        content_encoding: str | None = None,
        message_id: str | None = None,
    ) -> None:
        self.body = body
        self.headers = headers or {}
        self.content_type = content_type
        self.content_encoding = content_encoding
        self.message_id = message_id
        self.ack_calls = 0
        self.nack_calls: list[bool] = []  # requeue values

    async def ack(self, multiple: bool = False) -> None:
        self.ack_calls += 1

    async def nack(self, multiple: bool = False, requeue: bool = True) -> None:
        self.nack_calls.append(requeue)


class FakeExchange:
    def __init__(self, *, fail: bool = False) -> None:
        self.published: list[tuple[Any, str]] = []
        self.fail = fail

    async def publish(
        self,
        message: Any,
        routing_key: str = "",
        *,
        mandatory: bool = True,
        immediate: bool = False,
        timeout: float | None = None,
    ) -> None:
        if self.fail:
            raise RuntimeError("boom")
        self.published.append((message, routing_key))


class FakeRegistry:
    def __init__(self, handlers: dict[str, Handler] | None = None) -> None:
        self._handlers = handlers or {}

    def handler_for(self, message_type: str) -> Handler | None:
        return self._handlers.get(message_type)


def _make_consumer() -> RabbitMQConsumer:
    fake_connection = cast(RabbitMQConnection, object())
    return RabbitMQConsumer(fake_connection, Config(url="amqp://guest:guest@localhost/"))


def _payload() -> AnyProto:
    any_proto = AnyProto()
    any_proto.type_url = f"type.googleapis.com/{MESSAGE_TYPE}"
    any_proto.value = b"x"
    return any_proto


def _encoded_message(**overrides: Any) -> bytes:
    defaults: dict[str, Any] = dict(
        id="018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21",
        message_type=MESSAGE_TYPE,
        payload=_payload(),
        created_at=datetime.now(UTC),
    )
    defaults.update(overrides)
    msg = Message(**defaults)
    return codec.encode(msg)


def _x_death_stage_entry(stage: int, *, count: int = 1, reason: str = "expired") -> dict[str, Any]:
    return {
        "queue": f"{SOURCE}.retry.{stage}",
        "reason": reason,
        "count": count,
        "routing-keys": [f"{SOURCE}.retry.{stage}"],
        "time": datetime.now(UTC),
    }


async def _handle(
    consumer: RabbitMQConsumer,
    dlx: FakeExchange,
    delivery: FakeDelivery,
    registry: FakeRegistry,
    *,
    max_retries: int = NUM_STAGES,
    num_stages: int = NUM_STAGES,
) -> None:
    await consumer._handle_delivery(
        dlx,
        SOURCE,
        delivery,
        registry,
        max_retries,
        num_stages,  # type: ignore[arg-type]
    )


@pytest.mark.asyncio
async def test_undecodable_body_is_parked_raw_with_failure_header() -> None:
    consumer = _make_consumer()
    dlx = FakeExchange()
    delivery = FakeDelivery(b"not valid protobuf at all, definitely", message_id="abc")

    async def handler(_: Message) -> None:
        raise AssertionError("handler must not be invoked for undecodable bodies")

    registry = FakeRegistry({MESSAGE_TYPE: handler})
    await _handle(consumer, dlx, delivery, registry)

    assert delivery.ack_calls == 1
    assert not delivery.nack_calls
    assert len(dlx.published) == 1
    pub, routing_key = dlx.published[0]
    assert routing_key == parking_routing_key(SOURCE) == "orders.created.parking"
    assert pub.body == b"not valid protobuf at all, definitely"
    assert pub.headers[HEADER_FAILURE_REASON] == "decode_error"


@pytest.mark.asyncio
async def test_retry_budget_exhausted_parks_without_invoking_handler() -> None:
    consumer = _make_consumer()
    dlx = FakeExchange()
    delivery = FakeDelivery(
        _encoded_message(),
        headers={"x-death": [_x_death_stage_entry(NUM_STAGES, count=NUM_STAGES)]},
    )

    async def handler(_: Message) -> None:
        raise AssertionError("handler must not be invoked once the retry budget is exhausted")

    registry = FakeRegistry({MESSAGE_TYPE: handler})
    await _handle(consumer, dlx, delivery, registry)

    assert delivery.ack_calls == 1
    assert len(dlx.published) == 1
    pub, routing_key = dlx.published[0]
    assert routing_key == "orders.created.parking"
    decoded = codec.decode(pub.body)
    assert decoded.dead_letter is not None
    assert decoded.dead_letter.failure_reason == "max_retries_exceeded"
    assert decoded.dead_letter.retry_count == NUM_STAGES
    assert decoded.dead_letter.retry_stage == NUM_STAGES
    assert decoded.dead_letter.max_retry_stages == NUM_STAGES
    assert decoded.dead_letter.original_routing_key == SOURCE


@pytest.mark.asyncio
async def test_handler_success_is_acked() -> None:
    consumer = _make_consumer()
    dlx = FakeExchange()
    delivery = FakeDelivery(_encoded_message())

    calls: list[Message] = []

    async def handler(message: Message) -> None:
        calls.append(message)

    registry = FakeRegistry({MESSAGE_TYPE: handler})
    await _handle(consumer, dlx, delivery, registry)

    assert len(calls) == 1
    assert delivery.ack_calls == 1
    assert not delivery.nack_calls
    assert not dlx.published


@pytest.mark.asyncio
async def test_unregistered_message_type_is_parked_without_invoking_any_handler() -> None:
    consumer = _make_consumer()
    dlx = FakeExchange()
    delivery = FakeDelivery(_encoded_message())

    registry = FakeRegistry()  # nothing registered for MESSAGE_TYPE

    await _handle(consumer, dlx, delivery, registry)

    assert delivery.ack_calls == 1
    assert not delivery.nack_calls
    pub, routing_key = dlx.published[0]
    assert routing_key == "orders.created.parking"
    decoded = codec.decode(pub.body)
    assert decoded.dead_letter is not None
    assert decoded.dead_letter.failure_reason == "unregistered_message_type"
    assert decoded.dead_letter.retry_count == 1
    assert decoded.dead_letter.retry_stage == 1
    assert decoded.dead_letter.max_retry_stages == NUM_STAGES


@pytest.mark.asyncio
async def test_handler_transient_exception_escalates_to_stage_one() -> None:
    """First-ever failure (no x-death yet): NEVER a native nack anymore --
    a manual publish directly to stage 1's retry queue, then ack."""
    consumer = _make_consumer()
    dlx = FakeExchange()
    delivery = FakeDelivery(_encoded_message())

    async def handler(_: Message) -> None:
        raise TimeoutError("downstream dependency timed out")

    registry = FakeRegistry({MESSAGE_TYPE: handler})
    await _handle(consumer, dlx, delivery, registry)

    assert delivery.ack_calls == 1
    assert not delivery.nack_calls  # native nack/reject is never used in cycle 2
    assert len(dlx.published) == 1
    pub, routing_key = dlx.published[0]
    assert routing_key == "orders.created.retry.1"
    # The body is forwarded verbatim (not re-encoded) for a non-terminal
    # escalation hop.
    assert pub.body == delivery.body


@pytest.mark.asyncio
async def test_handler_transient_exception_escalates_from_stage_two_to_three() -> None:
    consumer = _make_consumer()
    dlx = FakeExchange()
    # A message currently AT stage 2 carries one native x-death entry per
    # stage already visited (stage 1, then stage 2) -- retry_count == 2 ==
    # retry_stage under normal tiered-retry operation (see
    # messagebus.rabbitmq.deadletter's module docstring).
    delivery = FakeDelivery(
        _encoded_message(),
        headers={"x-death": [_x_death_stage_entry(2), _x_death_stage_entry(1)]},
    )

    async def handler(_: Message) -> None:
        raise TimeoutError("downstream dependency timed out")

    registry = FakeRegistry({MESSAGE_TYPE: handler})
    await _handle(consumer, dlx, delivery, registry)

    assert delivery.ack_calls == 1
    pub, routing_key = dlx.published[0]
    assert routing_key == "orders.created.retry.3"


@pytest.mark.asyncio
async def test_escalation_forwards_existing_x_death_header_unchanged() -> None:
    consumer = _make_consumer()
    dlx = FakeExchange()
    existing_headers = {"x-death": [_x_death_stage_entry(1)]}
    delivery = FakeDelivery(_encoded_message(), headers=existing_headers)

    async def handler(_: Message) -> None:
        raise TimeoutError("boom")

    registry = FakeRegistry({MESSAGE_TYPE: handler})
    await _handle(consumer, dlx, delivery, registry)

    pub, _routing_key = dlx.published[0]
    assert pub.headers["x-death"] == existing_headers["x-death"]


@pytest.mark.asyncio
async def test_escalation_beyond_declared_stages_falls_back_to_terminal_park() -> None:
    """Defensive guard against max_retries > num_stages misconfiguration:
    if the computed escalation target exceeds the number of ACTUALLY
    declared stages, the message is terminally parked instead of published
    to an undeclared stage queue."""
    consumer = _make_consumer()
    dlx = FakeExchange()
    # retry_count == 2 with only 2 declared stages -> decide_pre_handler
    # (max_retries=5, misconfigured/larger than num_stages) still lets the
    # handler run, but escalating to stage 3 would exceed num_stages=2.
    delivery = FakeDelivery(
        _encoded_message(),
        headers={"x-death": [_x_death_stage_entry(2), _x_death_stage_entry(1)]},
    )

    async def handler(_: Message) -> None:
        raise TimeoutError("boom")

    registry = FakeRegistry({MESSAGE_TYPE: handler})
    await _handle(consumer, dlx, delivery, registry, max_retries=5, num_stages=2)

    assert delivery.ack_calls == 1
    pub, routing_key = dlx.published[0]
    assert routing_key == "orders.created.parking"
    decoded = codec.decode(pub.body)
    assert decoded.dead_letter is not None
    assert decoded.dead_letter.failure_reason == "max_retries_exceeded"


@pytest.mark.asyncio
async def test_handler_poison_message_error_parks_with_custom_reason() -> None:
    consumer = _make_consumer()
    dlx = FakeExchange()
    delivery = FakeDelivery(_encoded_message())

    async def handler(_: Message) -> None:
        raise PoisonMessageError("resource_permanently_deleted")

    registry = FakeRegistry({MESSAGE_TYPE: handler})
    await _handle(consumer, dlx, delivery, registry)

    assert delivery.ack_calls == 1
    assert not delivery.nack_calls
    pub, routing_key = dlx.published[0]
    assert routing_key == "orders.created.parking"
    decoded = codec.decode(pub.body)
    assert decoded.dead_letter is not None
    assert decoded.dead_letter.failure_reason == "resource_permanently_deleted"
    assert decoded.dead_letter.retry_count == 1
    assert decoded.dead_letter.retry_stage == 1
    assert decoded.dead_letter.max_retry_stages == NUM_STAGES


@pytest.mark.asyncio
async def test_handler_cancellation_leaves_delivery_untouched() -> None:
    consumer = _make_consumer()
    dlx = FakeExchange()
    delivery = FakeDelivery(_encoded_message())

    async def handler(_: Message) -> None:
        raise asyncio.CancelledError()

    registry = FakeRegistry({MESSAGE_TYPE: handler})
    with pytest.raises(asyncio.CancelledError):
        await _handle(consumer, dlx, delivery, registry)

    assert delivery.ack_calls == 0
    assert not delivery.nack_calls
    assert not dlx.published


@pytest.mark.asyncio
async def test_publish_failure_leaves_delivery_unacked() -> None:
    consumer = _make_consumer()
    dlx = FakeExchange(fail=True)
    delivery = FakeDelivery(b"not valid protobuf at all, definitely")

    async def handler(_: Message) -> None:
        raise AssertionError("handler must not be invoked for undecodable bodies")

    registry = FakeRegistry({MESSAGE_TYPE: handler})
    await _handle(consumer, dlx, delivery, registry)

    # Publish-then-ack: if the publish itself fails, the original delivery
    # must be left unacknowledged so RabbitMQ redelivers it and this
    # terminal path can run again.
    assert delivery.ack_calls == 0


@pytest.mark.asyncio
async def test_escalation_publish_failure_leaves_delivery_unacked() -> None:
    consumer = _make_consumer()
    dlx = FakeExchange(fail=True)
    delivery = FakeDelivery(_encoded_message())

    async def handler(_: Message) -> None:
        raise TimeoutError("boom")

    registry = FakeRegistry({MESSAGE_TYPE: handler})
    await _handle(consumer, dlx, delivery, registry)

    assert delivery.ack_calls == 0
