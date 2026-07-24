"""Tests for the error type hierarchy in messagebus.errors."""

from __future__ import annotations

from messagebus.errors import EnvelopeDecodeError, EnvelopeError, PoisonMessageError


def test_envelope_decode_error_is_an_envelope_error() -> None:
    assert issubclass(EnvelopeDecodeError, EnvelopeError)


def test_poison_message_error_is_not_an_envelope_error() -> None:
    # Handler-declared poison is a distinct signal from a wire decode
    # failure, even though the consumer treats both identically for
    # retry-budget purposes (see messagebus.consumer).
    assert not issubclass(PoisonMessageError, EnvelopeError)


def test_poison_message_error_reason_is_a_distinct_field() -> None:
    err = PoisonMessageError("payload_decode_error", "payload does not match its message_type")
    assert err.reason == "payload_decode_error"
    assert str(err) == "payload does not match its message_type"


def test_poison_message_error_without_explicit_message_uses_reason_as_message() -> None:
    # Existing single-argument call sites (PoisonMessageError("some_code"))
    # must keep working unchanged: str(exc) still reflects the reason when
    # no separate human-readable message is supplied.
    err = PoisonMessageError("payload_decode_error")
    assert err.reason == "payload_decode_error"
    assert str(err) == "payload_decode_error"


def test_poison_message_error_reason_can_be_empty() -> None:
    err = PoisonMessageError("")
    assert err.reason == ""
