# Message Envelope: Retry / Ack / RPC Contract (Prose Companion)

Status: CANONICAL prose companion
Wire format: **protobuf** (`messagebus.envelope.v1.Envelope`)
Applies to: all producers and consumers of this message bus, in any
language, on any provider.

## 0. What this document is (and isn't)

**The field-level wire shape is defined by the `.proto` file, not by this
document.** The single source of truth for the `Envelope`/`DeadLetter`/
`DeadLetterEvent`/`ErrorResponse` message shapes -- field names, numbers,
types, and per-field rationale -- is:

- [`messagebus/envelope/v1/envelope.proto`](https://github.com/JinishBhardwaj/message-bus-contracts/blob/main/envelope/proto/messagebus/envelope/v1/envelope.proto),
  in the [`message-bus-contracts`](https://github.com/JinishBhardwaj/message-bus-contracts)
  repo's `envelope/` artifact, and
- that same directory's companion
  [`DESIGN.md`](https://github.com/JinishBhardwaj/message-bus-contracts/blob/main/envelope/proto/messagebus/envelope/v1/DESIGN.md),
  which carries the full field-by-field rationale, the complete
  `failure_reason` vocabulary table, and the versioning/forward-compat
  approach.

This document does **not** repeat that field-level detail. It exists to
answer a different question: **given a decoded `Envelope`, what is this
bus's *behavioral* contract** -- how a `Consumer` maps a `Handler`'s
outcome onto ack/nack/reject, how the tiered-retry topology escalates a
failing message, what the codec hard-fails vs. soft-fails on, and how the
RPC layer built on top of all this behaves. That behavioral contract is
implemented in `src/messagebus/consumer.py` (the normative module
docstring), `src/messagebus/codec.py`, and `src/messagebus/rpc.py`; this
file is a prose summary of those three, not a substitute for reading them.

**This is the Python repo's copy.** The
[`message-bus-golang`](https://github.com/JinishBhardwaj/message-bus-golang)
repo's `docs/envelope.md` is this same document's Go counterpart. The two
files describe the *same* contract in the two languages' own prose; if
they are ever found to disagree about a behavior (not merely a
code-example syntax difference), that is a bug -- fix both together, in
the same change.

## 1. Wire format: protobuf, not JSON

Every envelope this bus produces or consumes is a serialized
`messagebus.envelope.v1.Envelope` protobuf message. There is no JSON
envelope wire format in this bus, past or present. Both language bindings
(`src/messagebus/codec.py` here; `bus/envelope_codec.go` in the Go repo)
translate between that wire format and an idiomatic in-memory `Message`
type with the same field set, snake_case in both languages because the
proto's own field names already are.

## 2. The codec's requiredness contract

`messagebus.codec.decode`/`encode` (Python) and their Go equivalent apply
the exact same requiredness rules to the same four things, and both
languages classify identical wire bytes as poison identically:

- **Hard-fail on decode** (raises `EnvelopeDecodeError` /
  `messagebus.consumer.FAILURE_REASON_DECODE_ERROR`, a terminal poison
  outcome -- see Section 4): the bytes are not a valid `Envelope`
  serialization; `schema_version` is not one this codec understands;
  `id` is missing or is not a canonical, lowercase, hyphenated UUID
  string; `created_at` is absent (real proto3 singular-message-field
  presence, not a zero-value check); or `payload` is absent. These four
  conditions can never be fixed by redelivering the same bytes again, so
  no amount of retrying ever helps.
- **Soft-fail on decode, hard-fail on encode, for `dead_letter`**: a
  *present* `dead_letter` sub-message that is missing one of its own
  required sub-fields (`retry_count >= 1`, non-empty
  `original_routing_key`, non-empty `failure_reason`, a present
  `death_at`, and -- for every `history` entry -- a non-empty
  `failure_reason` and a present `death_at`) is deliberately **not** one
  of the hard-decode failures above: the overall `Message` still decodes
  successfully, with `dead_letter` treated as absent and a description of
  what was wrong recorded on the message's own `dead_letter_malformed`
  field (which a provider adapter SHOULD log). Delivery is never blocked
  by a malformed `dead_letter` -- it is diagnostic metadata, not
  business-critical. This asymmetry is deliberate: a *consumer* decoding
  bytes it did not produce (from a broker, or a potentially
  non-conformant remote producer) has no choice but to be lenient here;
  a *producer* about to encode a `dead_letter` that violates these same
  rules is a bug in this codebase's own adapter code and SHOULD fail
  loudly and immediately (`encode` hard-fails with the same rule set,
  minus the `history` check) rather than silently emit bytes a
  well-behaved decoder would later have to soft-fail-degrade.

## 3. ack / nack / reject, defined

Every `Consumer` implementation, in either language, maps a `Handler`'s
outcome onto exactly one of three provider-agnostic actions:

- **ack** -- processed successfully; the message is permanently removed
  from the source it was delivered from and never redelivered.
- **nack-with-requeue** -- an infra-level interruption, never a
  business-logic outcome: the consumer's own connection dropped
  mid-handler, or the handler's task was cancelled for a graceful
  shutdown before it ran to completion. This does **not** produce a
  dead-letter event and does **not** touch `dead_letter` at all -- no
  `failure_reason` is recorded, `retry_count` is left exactly as it was.
  An ordinary `Handler` exception never takes this path.
- **reject** (nack-without-requeue) -- the message failed; route it
  through the dead-letter path. This is the *only* outcome that creates
  or increments `dead_letter` metadata. Depending on where the message
  sits in its retry budget (Section 4), a rejected message either starts
  another tiered-retry cycle or lands permanently in the terminal
  parking/dead-letter destination -- both are "reject" from this
  contract's point of view; the distinction is encoded entirely in the
  retry budget, never in which broker primitive was used.

Every ordinary `Handler` exception results in reject, never
nack-with-requeue. A Go caller and a Python caller of equivalent adapters
observe identical behavior here; only the language-idiomatic syntax for
signalling an outcome differs (Go: return an `error`; Python: raise, or
return normally for success).

## 4. Tiered, escalating retry topology

This bus does not offer a single fixed retry delay. Each source is
configured with **`N` ordered retry stages**, each with its own,
escalating TTL -- for example 5 minutes, then 1 hour, then 6 hours, then
however many further stages a deployment wants.

**Both `N` (the number of stages) and every stage's TTL are configured by
the calling application, per source** -- there is nothing library-fixed
about any particular stage count or duration. A provider adapter ships a
built-in *default* schedule purely as a convenience for callers who don't
need to tune it (see the RabbitMQ adapter's `DEFAULT_RETRY_STAGE_TTLS` /
its Go equivalent for that default's current value); it is not a ceiling
or a required shape, and an application is free to configure however many
stages, with whatever TTLs, its own operational needs call for. Whatever
is chosen, `max_retries` for a `Consumer.consume` call against that
source **MUST equal `N`**, so the retry-budget check (below) and the
topology agree on exactly when a message is terminally exhausted.

Escalation, in outline:

1. A `Handler` failure on a message currently at stage `k` routes it to
   stage `k`'s own retry destination, where it waits stage `k`'s TTL.
2. On that TTL's expiry, the provider's own native dead-letter mechanism
   bounces the message back to the main source for redelivery to a
   `Handler` -- no application-level timer, sleep, or polling loop is
   involved anywhere in this path; the wait is 100% native to the
   provider.
3. A further `Handler` failure escalates the message to stage `k+1`
   (the next, longer TTL).
4. A `Handler` failure at the **final** configured stage (`k == N`)
   rejects the message straight to the terminal parking/dead-letter
   destination instead of escalating further.

`dead_letter.retry_stage` (1-indexed) and `dead_letter.max_retry_stages`
let a consumer read, directly off the envelope, which tier a message is
in *right now* and whether that is the terminal tier
(`retry_stage >= max_retry_stages`), without reconstructing that from
`retry_count` and out-of-band, per-source configuration the consumer may
not even have visibility into. `dead_letter.retry_count` remains the
count of dead-letter *events* (not delivery attempts) across the
message's whole lifetime, and is what the retry-budget check itself
reads.

## 5. The retry budget, and poison messages

Before invoking a `Handler`, a `Consumer` inspects the incoming message's
`dead_letter` metadata, if any:

- If absent, or `dead_letter.retry_count < max_retries`: invoke the
  `Handler`. A normal return is **ack**. A raised
  `messagebus.errors.PoisonMessageError` (or the Go equivalent) is a
  terminal **reject**, bypassing the retry budget entirely, regardless of
  `retry_count`. Any other raised exception is **reject**, which starts
  (or escalates) a tiered-retry cycle per Section 4.
- If `dead_letter.retry_count >= max_retries`: the `Handler` is **never
  invoked**. The consumer immediately performs a terminal reject with
  `failure_reason = "max_retries_exceeded"`.

A message becomes **poison** -- skip the retry budget entirely, reject
immediately, regardless of how much budget remains -- in exactly three
ways:

1. **Decode-time poison**: the envelope itself fails to decode (Section
   2's hard-fail list). `failure_reason = "decode_error"`.
2. **Dispatch-time poison**: the envelope decoded fine, but its
   `message_type` has no handler registered in the `HandlerRegistry` a
   `consume` call was given. No amount of redelivery changes which
   handlers are registered. `failure_reason =
   "unregistered_message_type"`.
3. **Handler-declared poison**: the `Handler` itself determines the
   message can never succeed (e.g. unpacking `payload` into the concrete
   type `message_type` claims fails -- `failure_reason =
   "payload_decode_error"` -- or any other application-supplied reason
   via `PoisonMessageError`'s `reason` parameter).

## 6. `failure_reason` vocabulary

`dead_letter.failure_reason` is a plain string, not a closed enum, by
design: the vocabulary grows additively, by documentation update only,
with no schema change -- see `envelope.proto`'s `DeadLetter.failure_reason`
comment and `DESIGN.md` Section 3 for the full rationale and the
authoritative table. Summarized here:

| Value | Terminal (bus-assigned poison / retry-exhausted)? | Meaning |
|---|---|---|
| `decode_error` | Yes | The envelope itself failed to decode. Section 2/5 case 1. |
| `unregistered_message_type` | Yes | `message_type` has no registered handler. Section 5 case 2. New in cycle 2. |
| `payload_decode_error` | Yes | `message_type` was recognized but unpacking `payload` into that type failed. Section 5 case 3. New in cycle 2. |
| `max_retries_exceeded` | Yes | The retry budget (Section 5) is exhausted. The sole bus-assigned terminal reason for an otherwise-ordinary (non-poison) message. |
| `rpc_timeout` | **No** -- in-flight retry-cycle hop reason | An RPC caller's own timeout/cancellation fired before a correlated reply arrived (Section 7). Escalates like any other transient `Handler` failure. New in cycle 2. |
| `reply_undeliverable` | **No** -- in-flight retry-cycle hop reason | An RPC handler's reply could not be published to `reply_to` (Section 7). Escalates like any other transient `Handler` failure. New in cycle 2. |
| `rejected`, `expired`, `maxlen`, and other provider-native reasons | No -- in-flight retry-cycle hop reason | Passed through as-is from the provider's own native dead-letter mechanism (e.g. RabbitMQ's `x-death` `reason`) during an ordinary, in-budget retry cycle. Never assigned by the consumer itself. |

Four new vocabulary values were introduced alongside the protobuf
envelope: `unregistered_message_type` and `payload_decode_error` are both
**terminal**, bus-assigned poison reasons (splitting what cycle-1's single
retired `unsupported_content_type` reason used to conflate, now that
`content_type` no longer exists on the wire -- see `DESIGN.md`'s
"Retirement of `unsupported_content_type`" section for the full
rationale); `rpc_timeout` and `reply_undeliverable` are both **non-terminal**,
in-flight hop reasons, meaningful only now that `reply_to`/`correlation_id`
formalize RPC as a first-class envelope concept. Do not confuse the two
categories: a "new in cycle 2" reason is not automatically a terminal one.

## 7. RPC: request/response over reply queues

Layered on top of everything above (`src/messagebus/rpc.py`; the Go
equivalent, `bus/rpc.go`), this bus offers request/response RPC using
ordinary publish/consume plumbing -- no separate RPC transport, no gRPC:

- A caller stamps `reply_to` (where the responder should send its
  response) and a fresh `correlation_id` onto its request envelope, then
  awaits a reply correlated by that `correlation_id`.
- **Timeout is purely caller-driven; there is no library-owned default.**
  In Python, a caller bounds a `call(...)` entirely with its own
  `async with asyncio.timeout(...):` (or any other cancellation of the
  surrounding task); the Go equivalent is a `context.Context` deadline
  passed to `Call`. If the reply never arrives before that fires, the
  call raises a typed timeout error carrying
  `failure_reason == "rpc_timeout"`, rather than letting a bare
  cancellation/timeout escape uninterpreted.
- **Error detection is purely by payload type, never a manual flag.** A
  responder-side handler that raises is auto-translated into an
  `ErrorResponse` reply (the envelope artifact's own type, never a
  business type); the caller auto-detects this purely from whether the
  correlated reply's `Any` payload's type URL identifies it as
  `ErrorResponse` versus the caller's own expected response type. There is
  no out-of-band "was this an error" flag either side has to check
  manually.
- **A reply that cannot be delivered is `reply_undeliverable`** (Section
  6): if the responder's attempt to publish its reply to `reply_to`
  itself fails, that is a non-terminal, ordinary failure that escalates
  through the same tiered-retry machinery (Section 4) as any other
  transient `Handler` failure -- never a poison outcome, since the
  request may well succeed on a subsequent delivery attempt.

## 8. Cross-language deltas (documented, behavior-preserving)

A Go caller and a Python caller of equivalent adapters observe identical
*behavior* under every contract described above. Exactly three
differences exist, and all three are language-idiom only, never a
semantic divergence:

1. **Timeout mechanism**: Go's RPC caller supplies a `context.Context`
   deadline; Python's supplies an `asyncio.timeout(...)` (or equivalent
   task cancellation). Both produce the same `rpc_timeout` outcome.
2. **How the response type is named**: Go's `Call[TReq, TResp](ctx, pub,
   dest, req) (TResp, error)` infers `TResp` from the call site's own
   generic instantiation; Python's `call(publisher, destination, req,
   response_class)` takes an explicit `response_class: type[RespT]`
   argument, since Python has no way to construct or unpack into a bare
   type parameter without a runtime value to name it. Both unpack the
   reply into the same concrete type.
3. **Default error `code` when a handler doesn't use the typed error
   helper**: Go's RPC framework falls back to `reflect.TypeOf(err)
   .String()`; Python's falls back to `type(exc).__name__`. Both are
   "the exception/error's own runtime type name," expressed the
   idiomatic way for each language's reflection facilities.

None of these three differences changes what a caller/responder observes
about ack/nack/reject, the retry budget, tiered-retry escalation, the
codec's requiredness rules, or the `failure_reason` vocabulary -- they are
listed here so a reader moving between this repo and
`message-bus-golang` isn't surprised by a call-site syntax difference and
mistakes it for a behavioral one.
