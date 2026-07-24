"""Envelope wire (de)serialization -- the protobuf codec.

--------------------------------------------------------------------------
Relocation note (cycle2.py_core_rebuild_precondition)
--------------------------------------------------------------------------

Cycle 1 shipped this module's logic as a FLAT ``src/messagebus/envelope.py``,
encoding/decoding the wire envelope as JSON. That flat module name collided
with the ``messagebus.envelope`` *subpackage* the
``messagebus-contracts-envelope`` distribution installs (which provides
``messagebus.envelope.v1.envelope_pb2``, the generated protobuf bindings for
the cycle-2 wire contract): a regular module ``messagebus/envelope.py``
cannot coexist with a package directory ``messagebus/envelope/`` at the same
import path. Since cycle 2 is a hard swap to protobuf (decision F -- the
JSON codec is fully removed, no parallel path), this logic is relocated,
whole, to ``messagebus.codec`` -- OFF the ``messagebus.envelope`` name
entirely -- so the contracts' ``messagebus.envelope.v1`` subpackage has that
name to itself. Every importer of the old ``messagebus.envelope`` module
(``messagebus/__init__.py``, ``messagebus/rabbitmq/consumer.py``,
``messagebus/rabbitmq/publisher.py``) was updated to import
``messagebus.codec`` instead, in the same commit that made this move.

--------------------------------------------------------------------------
What this module does
--------------------------------------------------------------------------

This is the single module responsible for translating between the
in-memory ``messagebus.message.Message`` type and the wire bytes defined by
the ``messagebus.envelope.v1.Envelope`` protobuf message (see that message's
own field comments, and its companion ``DESIGN.md``, in the
``message-bus-contracts`` repo's ``envelope/`` artifact). No other module in
this package should call ``Envelope().ParseFromString``/``SerializeToString``
directly, and no other module should need to know the wire field names --
that would violate this module's single responsibility.

Decode failures raise ``messagebus.errors.EnvelopeDecodeError`` for exactly
these hard-failure cases -- mirrored, field-for-field, from the Go
reference implementation's ``messageFromWireEnvelope``
(``message-bus-golang/bus/envelope_codec.go``):

* The bytes are not a valid serialization of ``Envelope`` at all (corrupt/
  truncated/malformed protobuf).
* ``id`` is missing (empty) or is not a canonical, lowercase, hyphenated
  UUID string.
* ``created_at`` is absent (``not env.HasField("created_at")``) -- see the
  note below on why this uses real proto3 presence, not a zero-value
  check.
* ``payload`` is absent (``not env.HasField("payload")``). ``encode()``
  enforces the same rule symmetrically (a ``Message`` whose ``payload`` is
  ``None`` at runtime cannot be encoded), exactly like the Go codec's
  ``newWireEnvelope`` hard-failing encode on a ``nil`` ``Payload``.

All four are *poison* messages -- see ``messagebus.consumer`` for how the
bus's retry contract treats them (``failure_reason = "decode_error"``).

Unlike the cycle-1 JSON codec, a malformed ``dead_letter`` sub-message is
never one of the above hard failures ON DECODE. Mirroring the Go codec's
``decodeDeadLetter``, a *present* ``dead_letter`` that is missing one of its
own required sub-fields (``retry_count >= 1``, non-empty
``original_routing_key``, non-empty ``failure_reason``, a present
``death_at``, and -- for every ``history`` entry -- a non-empty
``failure_reason`` and a present ``death_at``) is a deliberate *soft*
failure: the decoded ``Message`` gets ``dead_letter=None`` and
``dead_letter_malformed`` set to a description of what was wrong, and
decoding otherwise proceeds normally (delivery is not blocked). See
``Message.dead_letter_malformed``.

--------------------------------------------------------------------------
Encode-side dead_letter validation (PY-RABBIT-REBUILD, item 6:
encode_dead_letter_deferral)
--------------------------------------------------------------------------

``encode``, unlike ``decode``, DOES hard-fail (raises
``EnvelopeDecodeError``) when ``message.dead_letter`` is present but
malformed -- mirroring the Go codec's ``newWireEnvelope`` exactly, which
already enforces this on encode: ``retry_count >= 1``, non-empty
``original_routing_key``, non-empty ``failure_reason``, and a present
``death_at``. This is deliberately asymmetric with ``decode``'s soft-fail
behavior above (and, for the same reason, does NOT additionally validate
``history`` entries the way ``decode`` does -- Go's ``newWireEnvelope``
does not either): a *producer* about to emit a ``dead_letter`` sub-message
onto the wire is a bug in this codebase's own adapter code if it ever
supplies one that violates the wire contract's own required-field rules,
and SHOULD fail loudly and immediately rather than silently emit bytes a
well-behaved decoder would later have to soft-fail-degrade. A *consumer*
decoding bytes it did not produce, from a broker or a potentially
non-conformant remote producer, has no such luxury -- hence decode's softer
handling.

In practice, every RabbitMQ adapter code path that ever constructs a
``dead_letter`` for encoding (``messagebus.rabbitmq.consumer``'s terminal
parking republish) guarantees all four of these fields are populated,
applying its own defensive "never empty" fallbacks (see
``messagebus.rabbitmq.deadletter``'s and
``messagebus.rabbitmq.consumer``'s module docstrings, "encode_dead_letter_
deferral" sections) -- so this hard-fail exists purely as defense-in-depth
and is never actually triggered by this adapter's real code paths.

``schema_version`` (wire field 1) versions the *envelope's own* shape,
independent of ``message_type`` (which versions the *payload's* shape) --
see ``DESIGN.md`` Section 4. Every value this codec currently understands
decodes under "version 1" rules; ``0`` is reserved by the wire contract to
mean "producer predates versioning" and is treated identically to ``1``
(fall back to version-1 decoding rules, per the wire contract, rather than
rejecting the message outright). Any other value is a hard decode failure,
since this codec has no newer-version decoding rules to fall back to.

``created_at``/``dead_letter.death_at``/each ``dead_letter.history`` entry's
``death_at`` round-trip through ``google.protobuf.Timestamp``, always
normalized to UTC on both encode and decode. Earlier revisions of this
docstring claimed proto3's ``Timestamp`` has "no distinct unset wire
representation" and used that to justify never hard-failing decode on an
absent ``created_at`` -- that reasoning was wrong. ``created_at`` (like
``payload`` and ``dead_letter``) is a *singular message-typed* field on
``Envelope``, and singular message-typed fields in proto3 DO have real,
distinct field presence (unlike singular scalar fields, which do not):
``HasField`` reliably reports whether the field was explicitly set on the
wire versus left entirely absent. This codec therefore uses
``env.HasField("created_at")`` to hard-fail decode exactly when Go's
``messageFromWireEnvelope`` does (its ``env.GetCreatedAt() == nil`` check),
so identical wire bytes classify as poison identically in both languages.
"""

from __future__ import annotations

import re
import uuid
from datetime import UTC, datetime
from typing import cast

from google.protobuf.any_pb2 import Any as AnyProto
from google.protobuf.message import DecodeError as ProtobufDecodeError

from messagebus.envelope.v1 import envelope_pb2
from messagebus.errors import EnvelopeDecodeError
from messagebus.message import DeadLetter, DeadLetterEvent, Message

# CONTENT_TYPE is the MIME-ish content-type string a provider adapter
# SHOULD use (e.g. as an AMQP ``content_type`` property) to describe a
# published message's body to the broker/other out-of-band tooling. It is
# NOT part of the wire envelope itself (there is no ``content_type`` field
# on ``Envelope`` -- see ``DESIGN.md`` Section 3, "Retirement of
# unsupported_content_type"); it exists purely for provider-level transport
# metadata, analogous to an HTTP ``Content-Type`` header on a request whose
# body is a serialized protobuf message.
CONTENT_TYPE = "application/vnd.google.protobuf; proto=messagebus.envelope.v1.Envelope"

# _SUPPORTED_SCHEMA_VERSIONS enumerates every Envelope.schema_version value
# this codec knows how to decode. 0 is the reserved "producer predates
# versioning" sentinel (DESIGN.md Section 4); this codec has only ever known
# version-1 rules, so 0 and 1 currently decode identically.
_SUPPORTED_SCHEMA_VERSIONS = frozenset({0, 1})

# CURRENT_SCHEMA_VERSION is the schema_version this codec's own encode()
# stamps onto every Envelope it produces, per the wire contract's
# requirement that "all producers on this schema MUST set this to 1."
CURRENT_SCHEMA_VERSION = 1

_UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


def encode(message: Message) -> bytes:
    """Serialize a ``Message`` to the canonical wire protobuf bytes.

    Stamps ``schema_version = CURRENT_SCHEMA_VERSION`` unconditionally, per
    the wire contract. Every optional scalar field (``provider``,
    ``reply_to``, ``correlation_id``) round-trips through proto3's own
    "unset scalar == zero value" semantics: an empty string on ``Message``
    produces an empty string on the wire, identical to the field never
    having been set at all -- there is no encode-time omission step to
    perform (unlike the cycle-1 JSON codec's ``omitempty``-style handling),
    because protobuf's wire format has no notion of an explicitly-present-
    but-empty scalar to distinguish from an absent one in the first place.

    Raises ``EnvelopeDecodeError`` if ``message.payload`` is ``None``,
    mirroring the Go codec's ``newWireEnvelope`` hard-failing encode on a
    ``nil`` ``Payload`` (``payload`` is a required field on both sides of
    the wire contract). ``Message.payload`` is typed as non-optional, so
    this only fires for a caller that has bypassed the type checker (e.g.
    ``dataclasses.replace``); it exists so that case fails fast with a
    clear, Go-parity error instead of an opaque error from protobuf's own
    ``CopyFrom``.

    Also raises ``EnvelopeDecodeError`` if ``message.dead_letter`` is
    present but malformed (``retry_count < 1``, empty
    ``original_routing_key``, empty ``failure_reason``, or a ``None``
    ``death_at``) -- see this module's docstring, "Encode-side dead_letter
    validation" section, and ``_validate_dead_letter_for_encode``.
    """
    if message.payload is None:
        raise EnvelopeDecodeError("payload is required and must not be None")
    if message.dead_letter is not None:
        _validate_dead_letter_for_encode(message.dead_letter)

    env = envelope_pb2.Envelope()
    env.schema_version = CURRENT_SCHEMA_VERSION
    env.id = message.id
    env.provider = message.provider
    env.created_at.FromDatetime(_to_utc(message.created_at))
    env.message_type = message.message_type
    env.payload.CopyFrom(message.payload)
    env.reply_to = message.reply_to
    env.correlation_id = message.correlation_id
    for key, value in message.headers.items():
        env.headers[key].CopyFrom(value)
    if message.dead_letter is not None:
        _encode_dead_letter(env.dead_letter, message.dead_letter)
    # cast: envelope_pb2 (messagebus.envelope.v1, a generated-code-only
    # distribution with no py.typed marker -- see pyproject.toml's mypy
    # override) is unstubbed, so `env` and everything derived from it is
    # typed Any to mypy; SerializeToString() genuinely always returns
    # bytes at runtime (it is CPython protobuf's own well-typed method).
    return cast(bytes, env.SerializeToString())


def decode(data: bytes) -> Message:
    """Deserialize wire protobuf bytes into a ``Message``.

    Raises ``EnvelopeDecodeError`` for any hard failure (see module
    docstring): bytes that are not a valid ``Envelope`` serialization, an
    unrecognized ``schema_version``, an ``id`` that is empty or not a
    canonical lowercase-hyphenated UUID string, an absent ``created_at``, or
    an absent ``payload``. Unrecognized/renumbered fields on the wire are
    handled entirely by protobuf's own additive-evolution parsing rules
    (unknown fields are silently retained/ignored by the underlying
    library), per ``DESIGN.md`` Section 4 -- there is nothing for this
    function to do about that case itself.

    A present-but-malformed ``dead_letter`` sub-message is deliberately
    NOT one of the above hard failures -- see ``_decode_dead_letter`` and
    ``Message.dead_letter_malformed``.
    """
    env = envelope_pb2.Envelope()
    try:
        env.ParseFromString(data)
    except ProtobufDecodeError as exc:
        raise EnvelopeDecodeError(f"envelope is not valid protobuf: {exc}") from exc

    if env.schema_version not in _SUPPORTED_SCHEMA_VERSIONS:
        raise EnvelopeDecodeError(
            f"unsupported envelope schema_version: {env.schema_version!r}"
        )

    _validate_id(env.id)

    # created_at and payload are both singular message-typed fields, so
    # HasField reports real proto3 presence (see module docstring) -- this
    # mirrors Go's messageFromWireEnvelope nil checks on
    # env.GetCreatedAt()/env.GetPayload() exactly, so identical wire bytes
    # classify as poison identically in both languages.
    if not env.HasField("created_at"):
        raise EnvelopeDecodeError("created_at is required and must not be absent")
    if not env.HasField("payload"):
        raise EnvelopeDecodeError("payload is required and must not be absent")

    payload = AnyProto()
    payload.CopyFrom(env.payload)

    headers = {key: _copy_any(value) for key, value in env.headers.items()}

    if env.HasField("dead_letter"):
        dead_letter, dead_letter_malformed = _decode_dead_letter(env.dead_letter)
    else:
        dead_letter, dead_letter_malformed = None, ""

    return Message(
        id=env.id,
        provider=env.provider,
        created_at=env.created_at.ToDatetime(tzinfo=UTC),
        message_type=env.message_type,
        payload=payload,
        reply_to=env.reply_to,
        correlation_id=env.correlation_id,
        headers=headers,
        dead_letter=dead_letter,
        dead_letter_malformed=dead_letter_malformed,
    )


def _validate_id(value: str) -> None:
    """Enforce the wire contract's ``id`` field rule: a canonical,
    lowercase, hyphenated 36-character UUID string. Mirrors cycle-1's
    ``message_id`` validation (``DESIGN.md``: "format and semantics ...
    otherwise unchanged")."""
    if not value:
        raise EnvelopeDecodeError("id is required and must not be empty")
    try:
        parsed = uuid.UUID(value)
    except (ValueError, AttributeError, TypeError) as exc:
        raise EnvelopeDecodeError(f"id is not a valid UUID: {value!r}") from exc
    if str(parsed) != value:
        raise EnvelopeDecodeError(f"id is not in canonical lowercase hyphenated form: {value!r}")


def _copy_any(value: AnyProto) -> AnyProto:
    """Return a detached copy of ``value``.

    Iterating a proto map field yields entries whose lifetime is bound to
    the parent message; copying defensively here means the returned
    ``Message.headers`` dict remains valid independent of whatever becomes
    of the ``Envelope`` this ``Message`` was decoded from.
    """
    copy = AnyProto()
    copy.CopyFrom(value)
    return copy


def _validate_dead_letter_for_encode(dl: DeadLetter) -> None:
    """Enforce the wire contract's ``dead_letter`` required-field rules on
    ENCODE, mirroring Go's ``newWireEnvelope`` (``message-bus-golang/bus/
    envelope_codec.go``) exactly: ``retry_count >= 1``, non-empty
    ``original_routing_key``, non-empty ``failure_reason``, and a present
    ``death_at``. Unlike ``_decode_dead_letter`` below, this does NOT also
    validate ``history`` entries -- Go's encode-side validation does not
    either.

    ``death_at`` is typed as a non-optional ``datetime`` on ``DeadLetter``,
    so the ``is None`` check below mirrors this module's own
    ``payload is None`` check in ``encode``: it only fires for a caller
    that has bypassed the type checker, exactly analogous to Go's
    ``dl.DeathAt.IsZero()`` check against a Go ``time.Time`` zero value that
    Python's ``datetime`` has no equivalent sentinel for.

    Raises ``EnvelopeDecodeError`` (never returns a value) if any rule is
    violated. See this module's docstring, "Encode-side dead_letter
    validation" section, for why this hard-fails encode (rather than
    soft-failing, as ``_decode_dead_letter`` does).
    """
    if (
        dl.retry_count < 1
        or not dl.original_routing_key
        or not dl.failure_reason
        or dl.death_at is None
    ):
        raise EnvelopeDecodeError(
            "dead_letter.retry_count (>= 1), dead_letter.original_routing_key, "
            "dead_letter.failure_reason, and dead_letter.death_at are all required"
        )


def _encode_dead_letter(target: envelope_pb2.DeadLetter, dl: DeadLetter) -> None:
    # _validate_dead_letter_for_encode has already verified that
    # dl.death_at is not None before we reach here.
    assert dl.death_at is not None, "dead_letter.death_at is required"
    target.retry_count = dl.retry_count
    target.original_routing_key = dl.original_routing_key
    target.failure_reason = dl.failure_reason
    target.death_at.FromDatetime(_to_utc(dl.death_at))
    target.retry_stage = dl.retry_stage
    target.max_retry_stages = dl.max_retry_stages
    if dl.history:
        for event in dl.history:
            entry = target.history.add()
            entry.failure_reason = event.failure_reason
            # History entries may have None death_at from a malformed
            # foreign x-death entry; skip those rather than encoding them.
            if event.death_at is not None:
                entry.death_at.FromDatetime(_to_utc(event.death_at))


def _decode_dead_letter(proto_dl: envelope_pb2.DeadLetter) -> tuple[DeadLetter | None, str]:
    """Decode a present ``dead_letter`` sub-message, soft-failing exactly
    like Go's ``decodeDeadLetter`` (``message-bus-golang/bus/envelope_codec.go``).

    Returns ``(dead_letter, "")`` on success, or ``(None, reason)`` if the
    sub-message is present but violates one of its own required-field
    rules -- retry_count >= 1, non-empty original_routing_key, non-empty
    failure_reason, a present death_at, and (for every history entry) a
    non-empty failure_reason and a present death_at. This is a deliberate
    soft failure: it is the caller's job (``decode``) to still return a
    successfully-decoded ``Message`` with ``dead_letter=None`` and
    ``dead_letter_malformed`` set to the returned reason -- this function
    itself never raises.
    """
    if proto_dl.retry_count == 0:
        return None, "dead_letter.retry_count is required (must be >= 1)"
    if not proto_dl.original_routing_key:
        return None, "dead_letter.original_routing_key is required"
    if not proto_dl.failure_reason:
        return None, "dead_letter.failure_reason is required"
    if not proto_dl.HasField("death_at"):
        return None, "dead_letter.death_at is required"

    history: list[DeadLetterEvent] = []
    for i, event in enumerate(proto_dl.history):
        if not event.failure_reason or not event.HasField("death_at"):
            return None, f"dead_letter.history[{i}] is missing failure_reason or death_at"
        history.append(
            DeadLetterEvent(
                failure_reason=event.failure_reason,
                death_at=event.death_at.ToDatetime(tzinfo=UTC),
            )
        )

    return (
        DeadLetter(
            retry_count=proto_dl.retry_count,
            original_routing_key=proto_dl.original_routing_key,
            failure_reason=proto_dl.failure_reason,
            death_at=proto_dl.death_at.ToDatetime(tzinfo=UTC),
            history=tuple(history) or None,
            retry_stage=proto_dl.retry_stage,
            max_retry_stages=proto_dl.max_retry_stages,
        ),
        "",
    )


def _to_utc(dt: datetime) -> datetime:
    """Normalize ``dt`` to a UTC-aware ``datetime`` before handing it to
    ``google.protobuf.timestamp_pb2.Timestamp.FromDatetime``: a naive value
    is assumed to already be UTC (mirroring the cycle-1 codec's same
    assumption), and a timezone-aware value is converted."""
    return dt.astimezone(UTC) if dt.tzinfo is not None else dt.replace(tzinfo=UTC)


__all__ = ["CONTENT_TYPE", "CURRENT_SCHEMA_VERSION", "decode", "encode"]
