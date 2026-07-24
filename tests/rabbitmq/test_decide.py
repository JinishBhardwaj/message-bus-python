"""Tests for messagebus.rabbitmq.decide: the pure ack/nack/reject/retry-budget
decision logic, mirroring the Go side's decide_test.go.
"""

from __future__ import annotations

import pytest

from messagebus.errors import PoisonMessageError
from messagebus.rabbitmq.decide import (
    FAILURE_REASON_MAX_RETRIES_EXCEEDED,
    Outcome,
    OutcomeKind,
    decide_post_handler,
    decide_pre_handler,
)


@pytest.mark.parametrize(
    ("retry_count", "max_retries", "want"),
    [
        (0, 5, Outcome(kind=OutcomeKind.PROCEED)),
        (4, 5, Outcome(kind=OutcomeKind.PROCEED)),
        (5, 5, Outcome(kind=OutcomeKind.REJECT, reason=FAILURE_REASON_MAX_RETRIES_EXCEEDED)),
        (9, 5, Outcome(kind=OutcomeKind.REJECT, reason=FAILURE_REASON_MAX_RETRIES_EXCEEDED)),
        (0, 0, Outcome(kind=OutcomeKind.REJECT, reason=FAILURE_REASON_MAX_RETRIES_EXCEEDED)),
    ],
    ids=[
        "first delivery, zero retries",
        "under budget",
        "exactly at ceiling",
        "over ceiling",
        "zero max retries, first attempt already over budget",
    ],
)
def test_decide_pre_handler(retry_count: int, max_retries: int, want: Outcome) -> None:
    assert decide_pre_handler(retry_count, max_retries) == want


def test_decide_post_handler_nil_error_is_ack() -> None:
    assert decide_post_handler(None) == Outcome(kind=OutcomeKind.ACK)


def test_decide_post_handler_plain_exception_is_nack() -> None:
    assert decide_post_handler(TimeoutError("transient boom")) == Outcome(kind=OutcomeKind.NACK)


def test_decide_post_handler_poison_message_error_is_reject_with_reason() -> None:
    got = decide_post_handler(PoisonMessageError("unsupported_content_type"))
    assert got == Outcome(kind=OutcomeKind.REJECT, reason="unsupported_content_type")


def test_decide_post_handler_poison_message_error_with_custom_reason() -> None:
    got = decide_post_handler(PoisonMessageError("resource_permanently_deleted"))
    assert got == Outcome(kind=OutcomeKind.REJECT, reason="resource_permanently_deleted")


def test_decide_post_handler_poison_message_error_with_no_reason_falls_back() -> None:
    got = decide_post_handler(PoisonMessageError(""))
    assert got == Outcome(kind=OutcomeKind.REJECT, reason="poison_message")


def test_decide_post_handler_subclass_of_poison_message_error_is_still_detected() -> None:
    class CustomPoison(PoisonMessageError):
        pass

    got = decide_post_handler(CustomPoison("poison"))
    assert got == Outcome(kind=OutcomeKind.REJECT, reason="poison")


def test_decide_post_handler_sources_reason_from_reason_field_not_str() -> None:
    # The human-readable message and the machine-readable reason can
    # differ; decide_post_handler MUST use exc.reason, never str(exc).
    got = decide_post_handler(
        PoisonMessageError("unsupported_content_type", "content type foo is not supported")
    )
    assert got == Outcome(kind=OutcomeKind.REJECT, reason="unsupported_content_type")
