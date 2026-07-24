"""Translation of RabbitMQ's native ``x-death`` AMQP header into the
provider-agnostic ``messagebus.message.DeadLetter`` shape, INCLUDING the
tiered-retry-stage fields (``retry_stage``/``max_retry_stages``) -- cycle 2 /
PY-RABBIT-REBUILD.

Mirrors the Go adapter's ``bus/rabbitmq/deadletter.go`` field-for-field. This
is the ONLY place in this adapter that reads ``x-death``. Whatever a
message's JSON/protobuf body claims about ``dead_letter`` is NEVER trusted
for this purpose -- ``retry_count``/``retry_stage`` and the rest of
``DeadLetter`` are always provider-surfaced fresh from this header on every
single delivery, per ``messagebus.consumer`` Section 4.

This module is deliberately pure Python -- it operates on plain
``Mapping``/``Sequence`` values (whatever aio-pika happens to hand back for
``IncomingMessage.headers``), never on an aio-pika type directly, so it can
be unit-tested with fake/constructed header dicts, no live broker required.

--------------------------------------------------------------------------
Cycle-2 rebuild: which x-death entries carry this source's tiered-retry
history
--------------------------------------------------------------------------

Cycle 1's topology produced exactly TWO ``x-death`` entries per retry cycle
(a "rejected" entry from the main queue's native reject, immediately
followed by an "expired" entry from the one retry queue's TTL bounce-back),
and the mapping picked whichever entry's ``queue`` field equaled the main
queue/source name.

Cycle 2's tiered-retry topology (``messagebus.rabbitmq.topology``) changes
this: the main queue carries no dead-letter arguments at all (a queue's
dead-letter target is fixed at declare time and cannot vary per message, so
it cannot express "escalate to whichever stage this message's retry count
says it should go to next" -- see ``topology``'s module docstring). Instead,
``messagebus.rabbitmq.consumer`` manually publishes a failed delivery
directly to the SELECTED retry-stage queue (``orders.created.retry.<stage>``
for the computed 1-indexed ``stage``) rather than relying on a native
main-queue reject. That manual publish is a plain AMQP publish, not a native
dead-letter event, so RabbitMQ does NOT append an ``x-death`` entry for it.
The one hop that remains fully native -- and therefore the one hop that
keeps appending real ``x-death`` entries -- is each retry-stage queue's own
TTL expiry bouncing the message back onto ``MAIN_EXCHANGE`` (routing key =
the source). That produces exactly ONE new native ``x-death`` entry per
retry cycle now (not two), with ``queue`` equal to
``orders.created.retry.<stage>`` for whichever stage the message was most
recently escalated to, and ``reason`` always the RabbitMQ-native string
``"expired"``.

So ``dead_letter_from_x_death`` selects every entry whose ``queue`` field
matches one of ``source``'s own retry-stage queue names
(``messagebus.rabbitmq.topology.parse_retry_stage``), rather than the
cycle-1 "entry whose queue equals the source itself" rule (no such entry is
ever produced by this adapter's own topology anymore -- that rule is kept
only as a defensive fallback for a non-conformant/foreign producer, below).
Under normal operation (a handler failure escalates by exactly one stage
per dead-letter event, never revisiting a stage), there is at most one
matching entry per stage, and:

* ``retry_stage`` = the highest stage number found among matching entries
  (the most recently reached stage).
* ``retry_count`` = the sum of every matching entry's ``count`` field
  (normally == the number of matching entries == ``retry_stage``, matching
  ``envelope.proto``'s documented ``DeadLetter`` invariant that
  ``retry_stage == retry_count`` for every message that has ever been
  dead-lettered under this bus's tiered-retry design).
* ``original_routing_key`` is NEVER read from a matching entry's
  ``routing-keys`` field: every such entry's ``routing-keys`` reflects the
  retry-stage queue's own internal routing key (e.g.
  ``"orders.created.retry.2"``), never the message's true original routing
  key, exactly the leak cycle 1 already had to guard against for its
  "expired" hop. It is always set to ``main_queue`` (the source) directly.
* ``failure_reason``/``death_at`` are read from the chosen (highest-stage)
  matching entry.
* ``history`` is still built from the FULL raw ``x-death`` array
  (oldest-first), not just the matching entries, so a consumer can see
  every hop -- including any entries produced by a non-conformant/foreign
  topology -- not only this adapter's own tiered-retry stage hops.

If NO entry matches any of this source's retry-stage queue names (e.g. the
message arrived with ``x-death`` metadata from some other, non-conformant
producer/topology), this function falls back to cycle 1's original
behavior: entry 0 (RabbitMQ documents ``x-death`` as most-recent-first),
``retry_stage`` defaulting to ``1`` (best-effort -- there is no reliable way
to recover a real stage number from a foreign topology), and
``original_routing_key`` read from that entry's own ``routing-keys`` field,
falling back to ``main_queue`` if empty.

--------------------------------------------------------------------------
encode_dead_letter_deferral: never surface an empty failure_reason
--------------------------------------------------------------------------

``messagebus.codec.encode`` (cycle-2 addition, item 6 of the
PY-RABBIT-REBUILD brief) now HARD-FAILS encoding a ``Message`` whose
``dead_letter`` is present but malformed (``retry_count < 1``, empty
``original_routing_key``, empty ``failure_reason``, or an absent
``death_at``) -- mirroring the Go codec's ``EncodeMessage``/
``newWireEnvelope``. A genuinely native ``x-death`` entry ALWAYS carries a
non-empty ``reason`` (RabbitMQ itself only ever writes one of
``"rejected"``, ``"expired"``, ``"maxlen"``), so this can only be empty for
a malformed/incomplete ``x-death`` entry (e.g. a non-conformant producer, or
a hand-constructed test fixture). To guarantee this adapter's own terminal
parking republish (``messagebus.rabbitmq.consumer._terminal_reject_message``)
never trips that new encode-time hard failure via a ``dead_letter.history``
entry inherited verbatim from ``dead_letter_from_x_death``'s own output,
every ``failure_reason`` this function produces -- both the top-level one
and every ``history`` entry's -- falls back to ``"poison_message"`` (the
same fallback string ``messagebus.rabbitmq.decide.decide_post_handler``
already uses for an empty handler-supplied ``PoisonMessageError`` reason)
whenever the underlying raw ``x-death`` entry's own ``reason`` field is
missing or empty. This resolves the "native x-death yielding empty
failure_reason" tension flagged during PY-CORE-REBUILD: after this
fallback, a ``DeadLetter``/``DeadLetterEvent`` this function returns can
never carry an empty ``failure_reason``, so the new encode-time validation
is defense-in-depth only and is never actually triggered by this adapter's
real code paths.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from messagebus.message import DeadLetter, DeadLetterEvent
from messagebus.rabbitmq.topology import X_DEATH_HEADER, parse_retry_stage

# _FALLBACK_FAILURE_REASON is substituted for any raw x-death entry's
# missing/empty "reason" field, both at the top level and within each
# history entry, so a DeadLetter/DeadLetterEvent this module returns never
# carries an empty failure_reason -- see this module's docstring,
# "encode_dead_letter_deferral" section.
_FALLBACK_FAILURE_REASON = "poison_message"


def dead_letter_from_x_death(
    headers: Mapping[str, Any] | None, main_queue: str, max_retry_stages: int
) -> DeadLetter | None:
    """Translate ``headers[X_DEATH_HEADER]`` (if present) into a
    ``DeadLetter``, including the tiered-retry-stage fields ``retry_stage``
    and ``max_retry_stages``.

    ``main_queue`` is the source/queue name being consumed (used both to
    recognize this source's own retry-stage queue names, per
    ``messagebus.rabbitmq.topology.parse_retry_stage``, and as the
    ``original_routing_key`` fallback). ``max_retry_stages`` is the number
    of tiered-retry stages configured for this source (``len(Config.
    retry_ttls)``), copied verbatim onto the returned ``DeadLetter`` so a
    consumer can tell "current stage / total stages" without any
    out-of-band configuration knowledge.

    Returns ``None`` if ``headers`` carries no ``x-death`` entries at all
    (the message has never been dead-lettered), which callers must treat as
    ``retry_count == 0``.
    """
    if not headers:
        return None
    raw = headers.get(X_DEATH_HEADER)
    if raw is None:
        return None
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
        return None

    entries: list[Mapping[str, Any]] = [e for e in raw if isinstance(e, Mapping)]
    if not entries:
        return None

    matches: list[tuple[int, Mapping[str, Any]]] = []
    for entry in entries:
        queue = entry.get("queue")
        if not isinstance(queue, str):
            continue
        stage = parse_retry_stage(queue, main_queue)
        if stage is not None:
            matches.append((stage, entry))

    if matches:
        retry_stage = max(stage for stage, _ in matches)
        chosen = next(entry for stage, entry in matches if stage == retry_stage)
        retry_count = sum(_x_death_count(entry) for _stage, entry in matches)
        if retry_count < 1:
            retry_count = retry_stage
        original_routing_key = main_queue
    else:
        chosen = entries[0]
        retry_stage = 1
        retry_count = _x_death_count(chosen)
        if retry_count < 1:
            # Reaching this function at all means at least one dead-letter
            # event occurred; never surface a retry_count of 0 for it (the
            # envelope wire contract requires dead_letter.retry_count >= 1).
            retry_count = 1
        original_routing_key = _x_death_routing_key(chosen) or main_queue

    failure_reason = _x_death_reason(chosen)
    death_at = _x_death_time(chosen)
    history = _x_death_history(entries) or None

    return DeadLetter(
        retry_count=retry_count,
        original_routing_key=original_routing_key,
        failure_reason=failure_reason,
        death_at=death_at,
        history=history,
        retry_stage=retry_stage,
        max_retry_stages=max_retry_stages,
    )


def _x_death_history(entries: Sequence[Mapping[str, Any]]) -> tuple[DeadLetterEvent, ...]:
    """Build an oldest-first ``DeadLetterEvent`` tuple from the full
    ``x-death`` array. RabbitMQ documents ``x-death`` as most-recent-first,
    so this reverses it."""
    return tuple(
        DeadLetterEvent(failure_reason=_x_death_reason(e), death_at=_x_death_time(e))
        for e in reversed(entries)
    )


def _x_death_count(entry: Mapping[str, Any]) -> int:
    value = entry.get("count")
    if isinstance(value, bool):
        return 0
    if isinstance(value, int):
        return value
    return 0


def _x_death_routing_key(entry: Mapping[str, Any]) -> str:
    routing_keys = entry.get("routing-keys")
    if not isinstance(routing_keys, Sequence) or isinstance(routing_keys, (str, bytes)):
        return ""
    if not routing_keys:
        return ""
    first = routing_keys[0]
    return first if isinstance(first, str) else ""


def _x_death_string(entry: Mapping[str, Any], key: str) -> str:
    value = entry.get(key)
    return value if isinstance(value, str) else ""


def _x_death_reason(entry: Mapping[str, Any]) -> str:
    """Read ``entry["reason"]``, falling back to ``_FALLBACK_FAILURE_REASON``
    if missing/empty -- see this module's docstring,
    "encode_dead_letter_deferral" section."""
    return _x_death_string(entry, "reason") or _FALLBACK_FAILURE_REASON


def _x_death_time(entry: Mapping[str, Any]) -> datetime | None:
    value = entry.get("time")
    if isinstance(value, datetime):
        return value.astimezone(UTC) if value.tzinfo is not None else value.replace(tzinfo=UTC)
    return None
