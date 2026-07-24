"""Provider-agnostic message types.

``Message`` and its nested ``DeadLetter``/``DeadLetterEvent`` types are the
in-memory representation of the wire envelope defined by the
``messagebus.envelope.v1.Envelope`` protobuf contract (see the
``messagebus-contracts-envelope`` distribution's
``messagebus/envelope/v1/envelope.proto`` and its companion ``DESIGN.md``,
both in the ``message-bus-contracts`` repo). This module has no knowledge of
how the envelope is put on or taken off the wire (that is
``messagebus.codec``'s job -- see that module's docstring for the C1
envelope.py -> messagebus.codec relocation history), of any broker, and no
knowledge of ack/nack/retry semantics (that is ``messagebus.consumer``'s
job). Keeping those concerns out of this module is deliberate (SRP): a
``Message`` is pure data.

Field-for-field, this is the cycle-2 protobuf ``Envelope`` shape, not the
cycle-1 JSON one: ``content_type`` is gone (superseded by ``message_type`` +
``payload``'s self-describing ``Any.type_url`` -- see ``DESIGN.md`` Section 3
"Retirement of unsupported_content_type"), ``message_id`` is renamed ``id``,
``created_at`` is still a UTC timestamp (now backed by
``google.protobuf.Timestamp`` rather than an ISO-8601 string), ``headers``
values are ``google.protobuf.Any`` rather than bare strings, and ``reply_to``
is new (RPC destination). ``DeadLetter`` gains ``retry_stage`` and
``max_retry_stages`` for the tiered-retry topology described in
``envelope.proto``'s ``DeadLetter`` doc comment and ``DESIGN.md`` Section 2
-- populating those two fields from a live broker's native tiered-retry
metadata is the RabbitMQ adapter's job (PY-RABBIT-REBUILD), not this
module's.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime

from google.protobuf.any_pb2 import Any as AnyProto


@dataclass(frozen=True, slots=True)
class DeadLetterEvent:
    """One historical dead-letter occurrence.

    Mirrors a single entry of the optional ``DeadLetter.history`` repeated
    field from ``envelope.proto``.
    """

    failure_reason: str
    death_at: datetime | None


@dataclass(frozen=True, slots=True)
class DeadLetter:
    """Provider-agnostic dead-letter/retry metadata.

    Mirrors the ``messagebus.envelope.v1.DeadLetter`` proto message. Present
    on a ``Message`` only once it has gone through at least one dead-letter
    event; see ``messagebus.consumer`` for exactly when that happens and how
    ``retry_count`` is interpreted.

    ``retry_stage``/``max_retry_stages`` express the tiered-retry-stage
    contract documented on the proto message and in ``DESIGN.md`` Section 2:
    the 1-indexed escalating retry tier this message is currently in, and
    the total number of stages configured for its source. They default to
    ``0`` (meaning "not yet populated by an adapter that understands tiered
    retry") so that adapters/tests predating tiered retry (this cycle's
    RabbitMQ adapter still declares only a single retry tier; full tiered
    escalation is PY-RABBIT-REBUILD's job) can keep constructing a
    ``DeadLetter`` without naming these two fields explicitly.
    """

    retry_count: int
    original_routing_key: str
    failure_reason: str
    death_at: datetime | None
    history: tuple[DeadLetterEvent, ...] | None = None
    retry_stage: int = 0
    max_retry_stages: int = 0


@dataclass(frozen=True, slots=True)
class Message:
    """Provider-agnostic message envelope.

    Field names here are the idiomatic Python (snake_case) in-memory names;
    they happen to already match the wire proto's (also snake_case, per the
    proto's field names) in-memory Python attribute names, but that is a
    convenience, not a requirement -- ``messagebus.codec`` is the only module
    that knows how this type maps to/from wire bytes, and is where any such
    mapping would live if the two ever needed to diverge.

    This type carries no broker-specific fields (no delivery tags, no
    channel handles, no ack/nack methods bound to it). Acknowledgement is a
    concern of ``messagebus.consumer`` and its provider adapters, not of the
    message itself.

    ``schema_version`` (the wire proto's own field 1) is deliberately NOT a
    field here: it is a decode-time branching concern owned entirely by
    ``messagebus.codec.decode`` (see that module's docstring), not a
    property meaningful to application code holding a ``Message``.

    ``payload`` is the opaque ``google.protobuf.Any``-boxed application
    payload; this package never unpacks it into a concrete business message
    type (DIP: core depends only on the envelope contracts distribution,
    never on any business-messages distribution) -- unpacking ``payload``
    into a concrete, registered type by ``message_type`` is the follow-on
    PY-REGISTRY task's job, layered on top of ``messagebus.registry``'s seam
    (see that module).

    ``headers`` defaults to an empty dict rather than ``None``, mirroring
    the wire proto's ``map<string, google.protobuf.Any>`` field, whose
    absent-vs-empty-map states are indistinguishable and MUST be treated
    identically by consumers.

    ``dead_letter_malformed`` is non-empty only when the wire envelope
    carried a ``dead_letter`` sub-message that failed to decode (e.g.
    missing a required sub-field such as ``retry_count`` or ``death_at``).
    In that case ``dead_letter`` is ``None`` (treated as absent) and this
    field carries a description of what was wrong, which the caller
    (typically a provider adapter) SHOULD log. This is a deliberately soft
    failure: it never fails the overall ``Message`` decode -- see
    ``messagebus.codec.decode``. Mirrors the Go side's
    ``Message.DeadLetterMalformed`` exactly, including the empty-string-
    means-absent convention used by every other optional string field on
    this type (``provider``, ``reply_to``, ``correlation_id``).
    """

    id: str
    message_type: str
    payload: AnyProto
    created_at: datetime
    provider: str = ""
    reply_to: str = ""
    correlation_id: str = ""
    headers: dict[str, AnyProto] = field(default_factory=dict)
    dead_letter: DeadLetter | None = None
    dead_letter_malformed: str = ""
