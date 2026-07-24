"""Tests for messagebus.rabbitmq.deadletter.dead_letter_from_x_death,
including the tiered-retry-stage mapping (retry_stage/max_retry_stages) and
the encode_dead_letter_deferral empty-failure_reason fallback.

Pure Python, fake/constructed x-death header dicts, no live broker required
-- mirroring the Go side's deadletter_test.go.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from messagebus.errors import EnvelopeDecodeError
from messagebus.message import Message
from messagebus.rabbitmq.deadletter import dead_letter_from_x_death

SOURCE = "orders.created"
MAX_STAGES = 3


def test_no_header_returns_none() -> None:
    assert dead_letter_from_x_death(None, SOURCE, MAX_STAGES) is None
    assert dead_letter_from_x_death({}, SOURCE, MAX_STAGES) is None
    assert dead_letter_from_x_death({"x-death": []}, SOURCE, MAX_STAGES) is None


def test_single_stage_one_expired_entry() -> None:
    death_at = datetime(2026, 7, 23, 14, 5, 47, tzinfo=UTC)
    headers = {
        "x-death": [
            {
                "queue": "orders.created.retry.1",
                "reason": "expired",
                "count": 1,
                "routing-keys": ["orders.created.retry.1"],
                "time": death_at,
            }
        ]
    }

    dl = dead_letter_from_x_death(headers, SOURCE, MAX_STAGES)

    assert dl is not None
    assert dl.retry_count == 1
    assert dl.retry_stage == 1
    assert dl.max_retry_stages == MAX_STAGES
    # original_routing_key is NEVER read from a matching stage entry's
    # routing-keys (that reflects the retry-stage queue's own internal
    # routing key, never the true original) -- always the source itself.
    assert dl.original_routing_key == SOURCE
    assert dl.failure_reason == "expired"
    assert dl.death_at == death_at


def test_escalated_to_stage_two_picks_highest_stage_entry() -> None:
    """Simulates a message that has bounced through stage 1 then escalated
    to stage 2: two native 'expired' x-death entries, one per stage queue
    name. retry_stage/retry_count must reflect stage 2, the most recent."""
    stage1_at = datetime(2026, 7, 23, 14, 5, 40, tzinfo=UTC)
    stage2_at = datetime(2026, 7, 23, 15, 5, 40, tzinfo=UTC)

    headers = {
        "x-death": [
            # Most-recent-first, as RabbitMQ documents it.
            {
                "queue": "orders.created.retry.2",
                "reason": "expired",
                "count": 1,
                "routing-keys": ["orders.created.retry.2"],
                "time": stage2_at,
            },
            {
                "queue": "orders.created.retry.1",
                "reason": "expired",
                "count": 1,
                "routing-keys": ["orders.created.retry.1"],
                "time": stage1_at,
            },
        ]
    }

    dl = dead_letter_from_x_death(headers, SOURCE, MAX_STAGES)

    assert dl is not None
    assert dl.retry_stage == 2
    assert dl.retry_count == 2  # sum of matching entries' counts
    assert dl.original_routing_key == SOURCE
    assert dl.failure_reason == "expired"
    assert dl.death_at == stage2_at
    assert dl.max_retry_stages == MAX_STAGES

    assert dl.history is not None
    assert len(dl.history) == 2
    # History is oldest-first and built from the FULL raw array.
    assert dl.history[0].death_at == stage1_at
    assert dl.history[1].death_at == stage2_at


def test_no_matching_stage_queue_falls_back_to_head_entry() -> None:
    """A foreign/non-conformant topology's x-death entries (queue name does
    not match this source's own retry-stage naming convention) fall back to
    cycle-1-style best-effort handling: entry 0, retry_stage defaults to 1."""
    death_at = datetime(2026, 7, 23, 14, 5, 47, tzinfo=UTC)
    headers = {
        "x-death": [
            {
                "queue": "some.other.queue",
                "reason": "maxlen",
                "count": 3,
                "routing-keys": ["some.other.routing.key"],
                "time": death_at,
            }
        ]
    }

    dl = dead_letter_from_x_death(headers, SOURCE, MAX_STAGES)

    assert dl is not None
    assert dl.retry_count == 3
    assert dl.retry_stage == 1
    assert dl.failure_reason == "maxlen"
    assert dl.original_routing_key == "some.other.routing.key"
    assert dl.max_retry_stages == MAX_STAGES


def test_missing_routing_keys_on_fallback_falls_back_to_main_queue() -> None:
    headers = {"x-death": [{"queue": "unrelated.queue", "reason": "maxlen", "count": 1}]}

    dl = dead_letter_from_x_death(headers, SOURCE, MAX_STAGES)

    assert dl is not None
    assert dl.original_routing_key == SOURCE
    assert dl.retry_count == 1


def test_zero_or_missing_count_on_fallback_never_surfaced_below_one() -> None:
    headers = {"x-death": [{"queue": "unrelated.queue", "reason": "maxlen"}]}

    dl = dead_letter_from_x_death(headers, SOURCE, MAX_STAGES)

    assert dl is not None
    assert dl.retry_count == 1, "envelope contract forbids retry_count < 1"


def test_missing_time_returns_none_death_at() -> None:
    """When the 'time' field is missing from an x-death entry, death_at is
    None, which will cause the message to fail encode validation."""
    headers = {"x-death": [{"queue": "orders.created.retry.1", "reason": "expired", "count": 1}]}

    dl = dead_letter_from_x_death(headers, SOURCE, MAX_STAGES)

    assert dl is not None
    assert dl.death_at is None


def test_missing_time_causes_encode_validation_failure() -> None:
    """A malformed DeadLetter with missing death_at (from a missing 'time'
    field in x-death) fails the encode-side validation, preventing the
    message from being encoded onto the wire. This mirrors Go's behavior."""
    import uuid

    from google.protobuf.any_pb2 import Any as AnyProto

    from messagebus.codec import encode

    headers = {"x-death": [{"queue": "orders.created.retry.1", "reason": "expired", "count": 1}]}
    dl = dead_letter_from_x_death(headers, SOURCE, MAX_STAGES)
    assert dl is not None
    assert dl.death_at is None

    # Try to encode a message with this malformed dead_letter
    payload = AnyProto()
    payload.type_url = "type.googleapis.com/test.Message"
    msg = Message(
        id=str(uuid.uuid4()),
        created_at=datetime.now(UTC),
        message_type="test.message",
        payload=payload,
        dead_letter=dl,
    )

    with pytest.raises(EnvelopeDecodeError) as exc_info:
        encode(msg)
    assert "death_at" in str(exc_info.value)


def test_naive_datetime_is_treated_as_utc() -> None:
    naive = datetime(2026, 7, 23, 14, 5, 47)
    headers = {
        "x-death": [
            {
                "queue": "orders.created.retry.1",
                "reason": "expired",
                "count": 1,
                "time": naive,
            }
        ]
    }

    dl = dead_letter_from_x_death(headers, SOURCE, MAX_STAGES)

    assert dl is not None
    assert dl.death_at == naive.replace(tzinfo=UTC)


def test_x_death_that_is_a_string_returns_none() -> None:
    """x-death must be a sequence; if it's a string (or bytes), return None
    rather than processing it as a sequence (which would iterate chars)."""
    headers = {"x-death": "not-a-sequence"}

    dl = dead_letter_from_x_death(headers, SOURCE, MAX_STAGES)

    assert dl is None


def test_x_death_that_is_bytes_returns_none() -> None:
    """x-death must be a sequence; bytes are a sequence type but should
    not be processed as x-death entries."""
    headers = {"x-death": b"not-a-sequence"}

    dl = dead_letter_from_x_death(headers, SOURCE, MAX_STAGES)

    assert dl is None


def test_x_death_with_non_mapping_entries_skips_them() -> None:
    """x-death entries that are not Mappings (dicts) should be skipped."""
    headers = {
        "x-death": [
            "not-a-dict",
            123,
            {"queue": "orders.created.retry.1", "reason": "expired", "count": 1},
        ]
    }

    dl = dead_letter_from_x_death(headers, SOURCE, MAX_STAGES)

    assert dl is not None
    # The mapping entry should still be found and used
    assert dl.retry_count == 1


def test_x_death_with_only_non_mapping_entries_returns_none() -> None:
    """If x-death is a sequence but contains only non-Mappings, return None."""
    headers = {"x-death": ["not-a-dict", 123, []]}

    dl = dead_letter_from_x_death(headers, SOURCE, MAX_STAGES)

    assert dl is None


# ---------------------------------------------------------------------------
# encode_dead_letter_deferral: missing/empty x-death "reason" never
# surfaces as an empty failure_reason (top level or history entries).
# ---------------------------------------------------------------------------


def test_missing_reason_on_matching_stage_entry_falls_back_to_poison_message() -> None:
    headers = {
        "x-death": [
            {
                "queue": "orders.created.retry.1",
                "count": 1,
                "time": datetime.now(UTC),
                # "reason" deliberately absent.
            }
        ]
    }

    dl = dead_letter_from_x_death(headers, SOURCE, MAX_STAGES)

    assert dl is not None
    assert dl.failure_reason == "poison_message"


def test_empty_reason_on_matching_stage_entry_falls_back_to_poison_message() -> None:
    headers = {
        "x-death": [
            {
                "queue": "orders.created.retry.1",
                "reason": "",
                "count": 1,
                "time": datetime.now(UTC),
            }
        ]
    }

    dl = dead_letter_from_x_death(headers, SOURCE, MAX_STAGES)

    assert dl is not None
    assert dl.failure_reason == "poison_message"


def test_missing_reason_on_fallback_entry_falls_back_to_poison_message() -> None:
    headers = {"x-death": [{"queue": "unrelated.queue", "count": 1, "time": datetime.now(UTC)}]}

    dl = dead_letter_from_x_death(headers, SOURCE, MAX_STAGES)

    assert dl is not None
    assert dl.failure_reason == "poison_message"


def test_history_entry_missing_reason_falls_back_to_poison_message() -> None:
    headers = {
        "x-death": [
            {
                "queue": "orders.created.retry.1",
                "reason": "expired",
                "count": 1,
                "time": datetime.now(UTC),
            },
            {
                "queue": "some.other.queue",
                "count": 1,
                "time": datetime.now(UTC),
                # "reason" deliberately absent -- e.g. a malformed history
                # entry from a foreign/non-conformant producer.
            },
        ]
    }

    dl = dead_letter_from_x_death(headers, SOURCE, MAX_STAGES)

    assert dl is not None
    assert dl.history is not None
    assert all(event.failure_reason for event in dl.history)
    assert "poison_message" in {event.failure_reason for event in dl.history}
