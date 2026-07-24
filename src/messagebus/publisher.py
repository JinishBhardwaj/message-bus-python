"""Publisher abstraction.

Mirrors the Go core's ``Publisher`` interface. A ``Publisher`` knows only
how to hand a ``Message`` to a broker under a routing key -- it has no
knowledge of consumption, acknowledgement, or retry (ISP: that is
``messagebus.consumer``'s concern). Connection lifecycle is also not this
protocol's concern (SRP: see ``messagebus.connection``); an implementation
composes a ``Connection`` internally rather than exposing it here.

Design note: this is defined as a ``typing.Protocol`` rather than an
``abc.ABC`` to mirror Go's implicit ("structural") interface
satisfaction -- a Go type satisfies an interface just by having the right
methods, with no explicit `implements` declaration, and
``typing.Protocol`` is the closest Python analogue to that. Any adapter
(a RabbitMQ adapter, or a test double) satisfies this protocol simply by
having a matching ``publish``/``close`` shape; it does not need to
inherit from anything in this module.
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from messagebus.message import Message


@runtime_checkable
class Publisher(Protocol):
    """Publishes messages to a routing key/topic on the bus.

    ``publish`` returns once the message has been handed off to the
    broker; whether that implies durable persistence is documented by the
    concrete adapter, not by this core protocol.
    """

    async def publish(self, routing_key: str, message: Message) -> None:
        """Publish ``message`` to ``routing_key``.

        ``routing_key`` is the provider-agnostic term used throughout
        this package (see ``docs/envelope.md`` Section 7) for
        "topic / subject / routing key" -- whatever the underlying
        provider calls the destination a message is published to.
        """
        ...

    async def close(self) -> None:
        """Release any resources held by this publisher. Idempotent."""
        ...
