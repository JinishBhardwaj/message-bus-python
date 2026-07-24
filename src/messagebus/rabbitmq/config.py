"""Configuration for the RabbitMQ adapter's connection and the small set of
topology parameters this package intentionally leaves operator-tunable.

Mirrors the Go adapter's ``bus/rabbitmq/config.go``. Every other topology
detail (exchange names, queue naming convention, routing keys) is a fixed
constant in ``messagebus.rabbitmq.topology`` rather than a ``Config`` field,
specifically so a second language binding can hardcode/derive identical
names without needing to receive this ``Config`` across a language boundary.

--------------------------------------------------------------------------
Cycle-2 rebuild: ``retry_ttl`` (single duration) -> ``retry_ttls`` (ordered
list)
--------------------------------------------------------------------------

Cycle 1's ``Config.retry_ttl`` was a single ``timedelta``: every source had
exactly one retry queue with one fixed TTL. Cycle 2's tiered-retry topology
(``messagebus.rabbitmq.topology``) needs ``N`` ordered, escalating TTLs --
one per retry stage -- so ``retry_ttl`` is replaced by ``retry_ttls: tuple[
timedelta, ...] | None``, an ORDERED list (index 0 == stage 1's TTL, index 1
== stage 2's, ...). ``len(retry_ttls)`` (after ``with_defaults()``) is the
number of tiered-retry stages, and therefore the ``max_retry_stages`` value
a ``Consumer.consume`` call's own ``max_retries`` argument MUST equal for
this topology to behave correctly end to end -- see
``messagebus.rabbitmq.consumer``'s module docstring for what this adapter
does defensively if a caller lets the two diverge.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Final

from messagebus.rabbitmq.topology import DEFAULT_RETRY_STAGE_TTLS

# DEFAULT_RECONNECT_DELAY is the default fixed backoff between automatic
# reconnect attempts when Config.reconnect_delay is unset. Mirrors the Go
# adapter's ``DefaultReconnectDelay``.
DEFAULT_RECONNECT_DELAY: Final[timedelta] = timedelta(seconds=2)

# DEFAULT_PREFETCH is the default consumer QoS prefetch count (how many
# unacknowledged deliveries RabbitMQ will push to this process at once) when
# Config.prefetch is unset. Mirrors the Go adapter's ``DefaultPrefetch``.
DEFAULT_PREFETCH: Final[int] = 16


@dataclass(frozen=True, slots=True)
class Config:
    """Configures the RabbitMQ adapter's connection and per-source retry
    delay, reconnect backoff, and consumer prefetch.

    ``url`` is the AMQP connection URL (e.g.
    ``"amqp://guest:guest@localhost:5672/"``). Required.

    ``retry_ttls`` overrides ``DEFAULT_RETRY_STAGE_TTLS``: the ORDERED list
    of escalating per-stage TTLs (index 0 == stage 1's TTL, etc.) a message
    waits, at each tiered-retry stage, before RabbitMQ dead-letters it back
    onto the main exchange for redelivery. ``None`` (or an empty tuple)
    means "use ``DEFAULT_RETRY_STAGE_TTLS``". ``len(retry_ttls)`` (after
    ``with_defaults()``) is this source's number of configured retry
    stages -- the value a ``Consumer.consume`` call's ``max_retries``
    argument MUST equal for the retry-budget check and the tiered-retry
    topology to agree on when a message is terminally exhausted.

    Changing this from the default on only one side of a deployment that
    shares a broker with another language binding does not break
    correctness (each retry-stage queue's TTL is a per-queue argument the
    first declarer sets, and AMQP topology declaration is idempotent only
    when arguments match byte-for-byte) but DOES require every process that
    might declare this source's topology first to agree on the same
    ordered list -- both its values AND its length -- or queue
    (re)declaration will fail with a 406 PRECONDITION_FAILED channel error.
    Leave at the default unless you have a specific reason not to.

    ``reconnect_delay`` overrides ``DEFAULT_RECONNECT_DELAY``: the backoff
    aio-pika waits between automatic reconnect attempts after the
    underlying connection drops. ``None`` (or a non-positive value) means
    "use ``DEFAULT_RECONNECT_DELAY``".

    ``prefetch`` overrides ``DEFAULT_PREFETCH``: the consumer QoS prefetch
    count. ``None`` (or a non-positive value) means "use
    ``DEFAULT_PREFETCH``". This is a purely local performance knob with no
    cross-language wire impact.
    """

    url: str
    retry_ttls: tuple[timedelta, ...] | None = None
    reconnect_delay: timedelta | None = None
    prefetch: int | None = None

    def with_defaults(self) -> Config:
        """Return a copy of ``self`` with every unset/non-positive tunable
        field replaced by its documented default."""
        return Config(
            url=self.url,
            retry_ttls=(self.retry_ttls if self.retry_ttls else DEFAULT_RETRY_STAGE_TTLS),
            reconnect_delay=(
                self.reconnect_delay
                if self.reconnect_delay is not None and self.reconnect_delay > timedelta(0)
                else DEFAULT_RECONNECT_DELAY
            ),
            prefetch=(
                self.prefetch
                if self.prefetch is not None and self.prefetch > 0
                else DEFAULT_PREFETCH
            ),
        )
