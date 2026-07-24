"""Tests for the provider-agnostic ``Message``/``DeadLetter`` types."""

from __future__ import annotations

import dataclasses
from datetime import UTC, datetime

import pytest
from google.protobuf.any_pb2 import Any as AnyProto

from messagebus.message import DeadLetter, DeadLetterEvent, Message

MESSAGE_ID = "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21"


def _payload(value: bytes = b"") -> AnyProto:
    any_proto = AnyProto()
    any_proto.type_url = "type.googleapis.com/acme.billing.v1.InvoiceCreated"
    any_proto.value = value
    return any_proto


def test_message_defaults() -> None:
    msg = Message(
        id=MESSAGE_ID,
        message_type="acme.billing.v1.InvoiceCreated",
        payload=_payload(),
        created_at=datetime(2026, 7, 23, 14, 2, 11, 483_000, tzinfo=UTC),
    )
    assert msg.provider == ""
    assert msg.reply_to == ""
    assert msg.correlation_id == ""
    assert msg.headers == {}
    assert msg.dead_letter is None
    assert msg.dead_letter_malformed == ""


def test_message_dead_letter_malformed_can_be_set_independently_of_dead_letter() -> None:
    """Mirrors the Go side's Message.DeadLetterMalformed: non-empty only
    when dead_letter is None (a present-but-invalid wire dead_letter
    sub-message soft-failed decode). Message itself does not enforce this
    invariant -- that is messagebus.codec.decode's job -- but the type must
    be able to represent it."""
    msg = Message(
        id=MESSAGE_ID,
        message_type="acme.billing.v1.InvoiceCreated",
        payload=_payload(),
        created_at=datetime(2026, 7, 23, 14, 2, 11, 483_000, tzinfo=UTC),
        dead_letter=None,
        dead_letter_malformed="dead_letter.retry_count is required (must be >= 1)",
    )
    assert msg.dead_letter is None
    assert msg.dead_letter_malformed == "dead_letter.retry_count is required (must be >= 1)"


def test_message_headers_default_is_independent_per_instance() -> None:
    a = Message(
        id=MESSAGE_ID,
        message_type="acme.billing.v1.InvoiceCreated",
        payload=_payload(),
        created_at=datetime.now(UTC),
    )
    b = Message(
        id="018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b22",
        message_type="acme.billing.v1.InvoiceCreated",
        payload=_payload(),
        created_at=datetime.now(UTC),
    )
    a.headers["x"] = _payload()
    assert b.headers == {}


def test_message_is_frozen() -> None:
    msg = Message(
        id=MESSAGE_ID,
        message_type="acme.billing.v1.InvoiceCreated",
        payload=_payload(),
        created_at=datetime.now(UTC),
    )
    with pytest.raises(dataclasses.FrozenInstanceError):
        msg.message_type = "acme.billing.v1.SomethingElse"  # type: ignore[misc]


def test_dead_letter_with_history() -> None:
    dl = DeadLetter(
        retry_count=2,
        original_routing_key="orders.created",
        failure_reason="handler_error",
        death_at=datetime(2026, 7, 23, 14, 5, 47, 19_000, tzinfo=UTC),
        history=(
            DeadLetterEvent(
                failure_reason="handler_error",
                death_at=datetime(2026, 7, 23, 14, 3, 0, 0, tzinfo=UTC),
            ),
        ),
    )
    assert dl.retry_count == 2
    assert dl.history is not None
    assert len(dl.history) == 1


def test_dead_letter_tiered_retry_fields_default_to_zero() -> None:
    dl = DeadLetter(
        retry_count=1,
        original_routing_key="orders.created",
        failure_reason="rejected",
        death_at=datetime.now(UTC),
    )
    assert dl.retry_stage == 0
    assert dl.max_retry_stages == 0


def test_dead_letter_tiered_retry_fields_can_be_set() -> None:
    dl = DeadLetter(
        retry_count=2,
        original_routing_key="orders.created",
        failure_reason="rejected",
        death_at=datetime.now(UTC),
        retry_stage=2,
        max_retry_stages=4,
    )
    assert dl.retry_stage == 2
    assert dl.max_retry_stages == 4
