"""Tests for messagebus.codec: the protobuf (de)serialization of the
``messagebus.envelope.v1.Envelope`` wire contract.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from google.protobuf.any_pb2 import Any as AnyProto
from messagebus.envelope.v1 import envelope_pb2

from messagebus.codec import CURRENT_SCHEMA_VERSION, decode, encode
from messagebus.errors import EnvelopeDecodeError
from messagebus.message import DeadLetter, DeadLetterEvent, Message

MESSAGE_ID = "018f1e0a-6b9b-7c31-9e3d-6a5b6b6f2b21"


def _payload(value: bytes = b"payload-bytes") -> AnyProto:
    any_proto = AnyProto()
    any_proto.type_url = "type.googleapis.com/acme.billing.v1.InvoiceCreated"
    any_proto.value = value
    return any_proto


def _minimal_message(**overrides: object) -> Message:
    defaults: dict[str, object] = dict(
        id=MESSAGE_ID,
        message_type="acme.billing.v1.InvoiceCreated",
        payload=_payload(),
        created_at=datetime(2026, 7, 23, 14, 2, 11, 483_000, tzinfo=UTC),
    )
    defaults.update(overrides)
    return Message(**defaults)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Round trip
# ---------------------------------------------------------------------------


def test_encode_decode_round_trip_minimal() -> None:
    msg = _minimal_message()
    data = encode(msg)
    decoded = decode(data)

    assert decoded.id == msg.id
    assert decoded.message_type == msg.message_type
    assert decoded.payload == msg.payload
    assert decoded.created_at == msg.created_at
    assert decoded.provider == ""
    assert decoded.reply_to == ""
    assert decoded.correlation_id == ""
    assert decoded.headers == {}
    assert decoded.dead_letter is None


def test_encode_decode_round_trip_full() -> None:
    msg = _minimal_message(
        provider="billing-service",
        reply_to="billing.replies",
        correlation_id="req-4f9a2b",
        headers={"tenant": _payload(b"acme-co")},
    )
    decoded = decode(encode(msg))

    assert decoded.provider == "billing-service"
    assert decoded.reply_to == "billing.replies"
    assert decoded.correlation_id == "req-4f9a2b"
    assert decoded.headers.keys() == {"tenant"}
    assert decoded.headers["tenant"] == _payload(b"acme-co")


def test_encode_decode_round_trip_with_dead_letter_and_history() -> None:
    dl = DeadLetter(
        retry_count=2,
        original_routing_key="orders.created",
        failure_reason="rejected",
        death_at=datetime(2026, 7, 23, 14, 5, 47, 19_000, tzinfo=UTC),
        history=(
            DeadLetterEvent(
                failure_reason="rejected",
                death_at=datetime(2026, 7, 23, 14, 3, 0, 0, tzinfo=UTC),
            ),
            DeadLetterEvent(
                failure_reason="rejected",
                death_at=datetime(2026, 7, 23, 14, 5, 47, 19_000, tzinfo=UTC),
            ),
        ),
        retry_stage=2,
        max_retry_stages=4,
    )
    msg = _minimal_message(dead_letter=dl)
    decoded = decode(encode(msg))

    assert decoded.dead_letter is not None
    assert decoded.dead_letter.retry_count == 2
    assert decoded.dead_letter.original_routing_key == "orders.created"
    assert decoded.dead_letter.failure_reason == "rejected"
    assert decoded.dead_letter.death_at == dl.death_at
    assert decoded.dead_letter.retry_stage == 2
    assert decoded.dead_letter.max_retry_stages == 4
    assert decoded.dead_letter.history is not None
    assert len(decoded.dead_letter.history) == 2
    assert decoded.dead_letter.history[0].failure_reason == "rejected"
    assert decoded.dead_letter_malformed == ""


def test_encode_stamps_current_schema_version() -> None:
    msg = _minimal_message()
    env = envelope_pb2.Envelope()
    env.ParseFromString(encode(msg))
    assert env.schema_version == CURRENT_SCHEMA_VERSION == 1


def test_naive_datetime_is_treated_as_utc() -> None:
    naive = datetime(2026, 7, 23, 14, 2, 11, 483_000)  # no tzinfo
    msg = _minimal_message(created_at=naive)
    decoded = decode(encode(msg))
    assert decoded.created_at == naive.replace(tzinfo=UTC)


def test_non_utc_timezone_is_normalized_on_encode() -> None:
    from datetime import timedelta, timezone

    plus_two = timezone(timedelta(hours=2))
    local = datetime(2026, 7, 23, 16, 2, 11, 483_000, tzinfo=plus_two)
    msg = _minimal_message(created_at=local)
    decoded = decode(encode(msg))
    assert decoded.created_at == datetime(2026, 7, 23, 14, 2, 11, 483_000, tzinfo=UTC)


# ---------------------------------------------------------------------------
# Decode failures (poison messages)
# ---------------------------------------------------------------------------


def test_decode_garbage_bytes_raises_envelope_decode_error() -> None:
    with pytest.raises(EnvelopeDecodeError):
        decode(b"\xff\xff\xff\xff\xff\xff\xff\xff not protobuf at all")


def test_decode_missing_id_raises_envelope_decode_error() -> None:
    env = envelope_pb2.Envelope()
    env.schema_version = 1
    env.message_type = "acme.billing.v1.InvoiceCreated"
    with pytest.raises(EnvelopeDecodeError, match="id"):
        decode(env.SerializeToString())


def test_decode_non_canonical_id_raises_envelope_decode_error() -> None:
    env = envelope_pb2.Envelope()
    env.schema_version = 1
    env.id = "NOT-A-UUID"
    with pytest.raises(EnvelopeDecodeError):
        decode(env.SerializeToString())


def test_decode_uppercase_uuid_is_rejected_as_non_canonical() -> None:
    env = envelope_pb2.Envelope()
    env.schema_version = 1
    env.id = MESSAGE_ID.upper()
    with pytest.raises(EnvelopeDecodeError):
        decode(env.SerializeToString())


def test_decode_unsupported_schema_version_raises() -> None:
    env = envelope_pb2.Envelope()
    env.schema_version = 99
    env.id = MESSAGE_ID
    with pytest.raises(EnvelopeDecodeError, match="schema_version"):
        decode(env.SerializeToString())


def test_decode_schema_version_zero_falls_back_to_version_one_rules() -> None:
    env = envelope_pb2.Envelope()
    env.schema_version = 0
    env.id = MESSAGE_ID
    env.message_type = "acme.billing.v1.InvoiceCreated"
    env.created_at.FromDatetime(datetime(2026, 7, 23, 14, 2, 11, tzinfo=UTC))
    env.payload.CopyFrom(_payload())
    decoded = decode(env.SerializeToString())
    assert decoded.id == MESSAGE_ID


def test_decode_absent_dead_letter_is_none() -> None:
    msg = _minimal_message()
    decoded = decode(encode(msg))
    assert decoded.dead_letter is None
    assert decoded.dead_letter_malformed == ""


def _valid_env() -> envelope_pb2.Envelope:
    """A wire envelope with every hard-required field (id, created_at,
    payload) already validly set, ready for a test to layer additional
    fields (e.g. dead_letter) onto before serializing."""
    env = envelope_pb2.Envelope()
    env.schema_version = 1
    env.id = MESSAGE_ID
    env.message_type = "acme.billing.v1.InvoiceCreated"
    env.created_at.FromDatetime(datetime(2026, 7, 23, 14, 2, 11, tzinfo=UTC))
    env.payload.CopyFrom(_payload())
    return env


# ---------------------------------------------------------------------------
# created_at / payload requiredness (mirrors Go's messageFromWireEnvelope
# nil checks on env.GetCreatedAt()/env.GetPayload() -- envelope_codec.go)
# ---------------------------------------------------------------------------


def test_decode_missing_created_at_raises_envelope_decode_error() -> None:
    env = envelope_pb2.Envelope()
    env.schema_version = 1
    env.id = MESSAGE_ID
    env.payload.CopyFrom(_payload())
    # env.created_at deliberately left unset (HasField("created_at") is False).
    with pytest.raises(EnvelopeDecodeError, match="created_at"):
        decode(env.SerializeToString())


def test_decode_missing_payload_raises_envelope_decode_error() -> None:
    env = envelope_pb2.Envelope()
    env.schema_version = 1
    env.id = MESSAGE_ID
    env.created_at.FromDatetime(datetime(2026, 7, 23, 14, 2, 11, tzinfo=UTC))
    # env.payload deliberately left unset (HasField("payload") is False).
    with pytest.raises(EnvelopeDecodeError, match="payload"):
        decode(env.SerializeToString())


def test_encode_missing_payload_raises_envelope_decode_error() -> None:
    msg = _minimal_message(payload=None)
    with pytest.raises(EnvelopeDecodeError, match="payload"):
        encode(msg)


# ---------------------------------------------------------------------------
# dead_letter soft-fail validation (mirrors Go's decodeDeadLetter --
# envelope_codec.go): a present-but-malformed dead_letter never fails the
# overall decode; it is dropped (dead_letter=None) and the reason surfaces
# on dead_letter_malformed, matching envelope.md Section 6 rule 8.
# ---------------------------------------------------------------------------


def _set_valid_dead_letter(env: envelope_pb2.Envelope) -> None:
    env.dead_letter.retry_count = 1
    env.dead_letter.original_routing_key = "orders.created"
    env.dead_letter.failure_reason = "rejected"
    env.dead_letter.death_at.FromDatetime(datetime(2026, 7, 23, 14, 5, 47, tzinfo=UTC))


def test_decode_dead_letter_missing_retry_count_soft_fails() -> None:
    env = _valid_env()
    _set_valid_dead_letter(env)
    env.dead_letter.retry_count = 0
    decoded = decode(env.SerializeToString())
    assert decoded.dead_letter is None
    assert decoded.dead_letter_malformed == "dead_letter.retry_count is required (must be >= 1)"


def test_decode_dead_letter_missing_original_routing_key_soft_fails() -> None:
    env = _valid_env()
    _set_valid_dead_letter(env)
    env.dead_letter.original_routing_key = ""
    decoded = decode(env.SerializeToString())
    assert decoded.dead_letter is None
    assert decoded.dead_letter_malformed == "dead_letter.original_routing_key is required"


def test_decode_dead_letter_missing_failure_reason_soft_fails() -> None:
    env = _valid_env()
    _set_valid_dead_letter(env)
    env.dead_letter.failure_reason = ""
    decoded = decode(env.SerializeToString())
    assert decoded.dead_letter is None
    assert decoded.dead_letter_malformed == "dead_letter.failure_reason is required"


def test_decode_dead_letter_missing_death_at_soft_fails() -> None:
    env = _valid_env()
    env.dead_letter.retry_count = 1
    env.dead_letter.original_routing_key = "orders.created"
    env.dead_letter.failure_reason = "rejected"
    # env.dead_letter.death_at deliberately left unset.
    decoded = decode(env.SerializeToString())
    assert decoded.dead_letter is None
    assert decoded.dead_letter_malformed == "dead_letter.death_at is required"


def test_decode_dead_letter_history_missing_failure_reason_soft_fails() -> None:
    env = _valid_env()
    _set_valid_dead_letter(env)
    event = env.dead_letter.history.add()
    event.death_at.FromDatetime(datetime(2026, 7, 23, 14, 3, 0, tzinfo=UTC))
    # event.failure_reason deliberately left empty.
    decoded = decode(env.SerializeToString())
    assert decoded.dead_letter is None
    assert (
        decoded.dead_letter_malformed
        == "dead_letter.history[0] is missing failure_reason or death_at"
    )


def test_decode_dead_letter_history_missing_death_at_soft_fails() -> None:
    env = _valid_env()
    _set_valid_dead_letter(env)
    event = env.dead_letter.history.add()
    event.failure_reason = "rejected"
    # event.death_at deliberately left unset.
    decoded = decode(env.SerializeToString())
    assert decoded.dead_letter is None
    assert (
        decoded.dead_letter_malformed
        == "dead_letter.history[0] is missing failure_reason or death_at"
    )


def test_decode_malformed_dead_letter_does_not_block_delivery() -> None:
    """A soft-failed dead_letter never raises -- decode() still returns a
    usable Message with every other field populated, so a Consumer can
    proceed to invoke a Handler (envelope.md Section 6 rule 8)."""
    env = _valid_env()
    _set_valid_dead_letter(env)
    env.dead_letter.retry_count = 0
    decoded = decode(env.SerializeToString())
    assert decoded.id == MESSAGE_ID
    assert decoded.payload == _payload()
    assert decoded.dead_letter is None
    assert decoded.dead_letter_malformed != ""


def test_decode_valid_dead_letter_round_trips_with_no_malformed_reason() -> None:
    env = _valid_env()
    _set_valid_dead_letter(env)
    decoded = decode(env.SerializeToString())
    assert decoded.dead_letter is not None
    assert decoded.dead_letter.retry_count == 1
    assert decoded.dead_letter_malformed == ""


# ---------------------------------------------------------------------------
# dead_letter HARD-fail validation on ENCODE (PY-RABBIT-REBUILD item 6:
# encode_dead_letter_deferral) -- mirrors Go's newWireEnvelope exactly, and
# is deliberately asymmetric with decode's soft-fail behavior above.
# ---------------------------------------------------------------------------


def _valid_dead_letter(**overrides: object) -> DeadLetter:
    defaults: dict[str, object] = dict(
        retry_count=1,
        original_routing_key="orders.created",
        failure_reason="rejected",
        death_at=datetime(2026, 7, 23, 14, 5, 47, tzinfo=UTC),
    )
    defaults.update(overrides)
    return DeadLetter(**defaults)  # type: ignore[arg-type]


def test_encode_valid_dead_letter_succeeds() -> None:
    msg = _minimal_message(dead_letter=_valid_dead_letter())
    encode(msg)  # must not raise


def test_encode_dead_letter_zero_retry_count_raises() -> None:
    msg = _minimal_message(dead_letter=_valid_dead_letter(retry_count=0))
    with pytest.raises(EnvelopeDecodeError, match="dead_letter"):
        encode(msg)


def test_encode_dead_letter_empty_original_routing_key_raises() -> None:
    msg = _minimal_message(dead_letter=_valid_dead_letter(original_routing_key=""))
    with pytest.raises(EnvelopeDecodeError, match="dead_letter"):
        encode(msg)


def test_encode_dead_letter_empty_failure_reason_raises() -> None:
    msg = _minimal_message(dead_letter=_valid_dead_letter(failure_reason=""))
    with pytest.raises(EnvelopeDecodeError, match="dead_letter"):
        encode(msg)


def test_encode_dead_letter_none_death_at_raises() -> None:
    msg = _minimal_message(dead_letter=_valid_dead_letter(death_at=None))
    with pytest.raises(EnvelopeDecodeError, match="dead_letter"):
        encode(msg)


def test_encode_dead_letter_does_not_validate_history_entries() -> None:
    """Mirrors Go's newWireEnvelope exactly: encode-side validation checks
    only the top-level dead_letter fields, not history entries (unlike
    decode's _decode_dead_letter, which does validate history)."""
    dl = _valid_dead_letter(
        history=(DeadLetterEvent(failure_reason="", death_at=datetime.now(UTC)),)
    )
    msg = _minimal_message(dead_letter=dl)
    encode(msg)  # must not raise despite the malformed history entry
