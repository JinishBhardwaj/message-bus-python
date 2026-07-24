"""Error types for the ``messagebus`` core.

These exceptions are the vocabulary the rest of this package (and any
provider adapter built on top of it) uses to signal envelope and handler
failures. See ``messagebus.consumer`` for how these exceptions map onto
the ack/nack/reject/dead-letter contract.
"""

from __future__ import annotations


class EnvelopeError(Exception):
    """Base class for all envelope encode/decode errors."""


class EnvelopeDecodeError(EnvelopeError):
    """Raised when a message body cannot be decoded into a valid envelope.

    This is the *poison message* signal for the wire format itself: it is
    raised for exactly the hard-failure cases documented on
    ``messagebus.codec`` -- malformed/corrupt protobuf bytes, an
    unrecognized ``schema_version``, or an ``id`` that is missing or not a
    canonical UUID string.

    A message that raises this error can never be successfully decoded no
    matter how many times it is redelivered -- the bytes on the wire do
    not change between delivery attempts. Consumers MUST treat this as
    terminal: reject the message immediately, bypassing the retry budget
    entirely (``messagebus.consumer.FAILURE_REASON_DECODE_ERROR``). See
    ``messagebus.consumer`` for the full contract.
    """


class PoisonMessageError(Exception):
    """May be raised by application ``Handler`` code to mark a message as
    permanently unprocessable, even though it decoded successfully.

    Use this when the *envelope* was well-formed but the handler has
    determined -- from the payload or from business context -- that no
    amount of retrying will ever let this message succeed (e.g. it
    references a resource that has been permanently deleted, or unpacking
    its payload into the concrete type its ``message_type`` claims fails).
    Raising this instead of a generic exception tells the consumer to
    skip the retry budget entirely and go straight to a terminal
    dead-letter outcome, the same way an ``EnvelopeDecodeError`` does. See
    ``messagebus.consumer`` for the full contract.

    Mirrors the Go side's ``bus.Reject(reason, err)``: ``reason`` is a
    distinct, machine-readable field -- a short, stable-vocabulary string
    (e.g. ``messagebus.consumer.FAILURE_REASON_PAYLOAD_DECODE_ERROR``, or a
    more specific application-assigned code) drawn from the same enumerated
    vocabulary documented in ``messagebus.consumer`` Section 3. A
    ``Consumer`` adapter MUST source a poison message's
    ``dead_letter.failure_reason`` from this ``reason`` field, never from
    ``str(exc)`` -- the latter is a free-text, human-readable message meant
    for logs/diagnostics, not for the stable, machine-readable
    ``failure_reason`` vocabulary that downstream tooling depends on.

    ``message``, if supplied, is a separate, optional human-readable
    description (analogous to wrapping an underlying ``err`` on the Go
    side); it becomes this exception's ``str()``/``args`` value, exactly
    like a plain ``Exception``. When omitted, ``reason`` itself is used as
    the human-readable message too, so existing single-argument call sites
    (``PoisonMessageError("payload_decode_error")``) continue to work
    unchanged.
    """

    def __init__(self, reason: str, message: str | None = None) -> None:
        self.reason = reason
        super().__init__(message if message is not None else reason)
