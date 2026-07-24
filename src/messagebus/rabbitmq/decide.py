"""Pure decision logic behind ``messagebus.consumer``'s
ack/nack/reject/retry-budget contract, factored out of
``messagebus.rabbitmq.consumer.RabbitMQConsumer`` so it can be unit-tested
without any AMQP dependency at all (no live broker, no fake channel needed).

Mirrors the Go adapter's ``bus/rabbitmq/decide.go`` field-for-field.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum, auto

from messagebus.errors import PoisonMessageError

# FAILURE_REASON_MAX_RETRIES_EXCEEDED is the sole bus-assigned terminal
# failure_reason for an otherwise-ordinary (non-poison) message, per
# messagebus.consumer Section 3, rule 4.
FAILURE_REASON_MAX_RETRIES_EXCEEDED = "max_retries_exceeded"

# FAILURE_REASON_DECODE_ERROR is the bus-assigned terminal poison
# failure_reason used when a delivery's body fails to decode as a valid
# envelope at all, per messagebus.consumer Section 3, case 1.
FAILURE_REASON_DECODE_ERROR = "decode_error"

# FAILURE_REASON_UNREGISTERED_MESSAGE_TYPE is the bus-assigned terminal
# poison failure_reason used when a delivery decodes fine but its
# message_type has no handler registered in the registry passed to
# consume(), per messagebus.consumer Section 3, case 2. New in cycle 2 --
# see messagebus.consumer's module docstring for the full vocabulary and
# messagebus.registry for the dispatch seam this reason feeds off of.
FAILURE_REASON_UNREGISTERED_MESSAGE_TYPE = "unregistered_message_type"


class OutcomeKind(Enum):
    """The three delivery outcomes from ``messagebus.consumer`` Section 2,
    plus a fourth internal-only value (``PROCEED``) used solely by
    ``decide_pre_handler`` to mean "under budget, invoke the handler."
    """

    PROCEED = auto()
    ACK = auto()
    NACK = auto()
    REJECT = auto()


@dataclass(frozen=True, slots=True)
class Outcome:
    """The result of either ``decide_pre_handler`` or
    ``decide_post_handler``. ``reason`` is populated only when
    ``kind is OutcomeKind.REJECT``.
    """

    kind: OutcomeKind
    reason: str = ""


def decide_pre_handler(retry_count: int, max_retries: int) -> Outcome:
    """Implement ``messagebus.consumer`` Section 4: the retry-budget check
    every ``Consumer`` implementation MUST perform, using the
    provider-surfaced ``retry_count``, before ever invoking the ``Handler``.
    A missing ``dead_letter`` on the incoming message must be translated to
    ``retry_count == 0`` by the caller before calling this function.

    Returns ``Outcome(OutcomeKind.PROCEED)`` if the handler should be
    invoked, or ``Outcome(OutcomeKind.REJECT, "max_retries_exceeded")`` if
    the budget is already exhausted and the handler must NOT be invoked at
    all.
    """
    if retry_count >= max_retries:
        return Outcome(kind=OutcomeKind.REJECT, reason=FAILURE_REASON_MAX_RETRIES_EXCEEDED)
    return Outcome(kind=OutcomeKind.PROCEED)


def decide_post_handler(exc: BaseException | None) -> Outcome:
    """Implement ``messagebus.consumer`` Section 1: the three outcomes a
    ``Handler``'s return value maps to, once it has actually returned (i.e.
    this is never called for an interrupted delivery -- see
    ``messagebus.rabbitmq.consumer``, which checks for
    ``asyncio.CancelledError`` before ever calling this).

    * ``exc is None``                        -> ``ACK``
    * ``isinstance(exc, PoisonMessageError)`` -> ``REJECT(reason=exc.reason)``
    * any other non-``None`` exception        -> ``NACK`` (transient;
      native DLX retry -- the caller maps this to a plain
      nack-without-requeue, i.e. "reject" in ``messagebus.consumer``'s
      vocabulary, which native RabbitMQ dead-lettering then bounces through
      the retry queue).
    """
    if exc is None:
        return Outcome(kind=OutcomeKind.ACK)
    if isinstance(exc, PoisonMessageError):
        # exc.reason is the handler-supplied, machine-readable reason
        # string per messagebus.consumer Section 3 ("Any other
        # handler-supplied reason string") and messagebus.errors'
        # PoisonMessageError docstring -- mirroring how the Go adapter
        # surfaces bus.Reject's reason. This is deliberately sourced from
        # exc.reason, NOT from str(exc): the latter is a free-text,
        # human-readable message that may differ from the stable
        # failure_reason vocabulary. A handler that wants the well-known
        # "unsupported_content_type" reason raises
        # PoisonMessageError("unsupported_content_type") itself; this
        # adapter never guesses that reason on the handler's behalf. The
        # "poison_message" fallback below only fires for the degenerate
        # case of a falsy/empty reason.
        reason = exc.reason or "poison_message"
        return Outcome(kind=OutcomeKind.REJECT, reason=reason)
    return Outcome(kind=OutcomeKind.NACK)
