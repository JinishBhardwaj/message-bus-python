"""``messagebus`` -- provider-agnostic message bus core.

Public API surface:

* ``Message``, ``DeadLetter``, ``DeadLetterEvent`` -- in-memory envelope
  types (see ``messagebus.message``).
* ``encode``, ``decode`` -- wire (de)serialization against the
  ``messagebus.envelope.v1.Envelope`` protobuf contract (see
  ``messagebus.codec``).
* ``Publisher`` -- publish-side abstraction (see ``messagebus.publisher``).
* ``Consumer``, ``Handler``, ``HandlerRegistry`` -- consume-side
  abstraction, the message_type-keyed dispatch seam, and the retry/ack/
  error semantics contract (see ``messagebus.consumer`` and
  ``messagebus.registry``).
* ``Connection`` -- connection lifecycle abstraction (see
  ``messagebus.connection``).
* ``EnvelopeError``, ``EnvelopeDecodeError``, ``PoisonMessageError`` --
  error vocabulary (see ``messagebus.errors``).

Three sibling modules build on top of this package's core without being
re-exported at this top level (consistent with how ``messagebus.factory``
and ``messagebus.rabbitmq`` are also reached via their own submodule path,
not this one): ``messagebus.factory`` (provider-agnostic
``Connection``/``Publisher``/``Consumer`` construction), ``messagebus.typed``
(typed handler-registration/typed-publish, layered on top of
``HandlerRegistry``/``Handler``), and ``messagebus.rpc`` (request/response
RPC over reply queues -- ``call``/``register_rpc_handler``/``as_rpc_error``
-- layered on top of ``messagebus.typed``/``Publisher``).

This package has no dependency on any broker SDK (no ``pika``, no
``aio-pika``). Provider adapters are separate packages/extras layered on
top of it. It depends on exactly one third-party distribution:
``messagebus-contracts-envelope`` (the generated ``messagebus.envelope.v1``
protobuf bindings) -- never on any business-messages distribution (DIP:
core knows the transport envelope only, never concrete business message
types).
"""

from __future__ import annotations

# --------------------------------------------------------------------------
# Coexistence with the messagebus.envelope.v1 namespace-package contribution
# (cycle2.py_core_rebuild_precondition)
# --------------------------------------------------------------------------
#
# This package (``messagebus``) is a REGULAR package: it has this
# __init__.py, and therefore a concrete on-disk __path__ (this directory).
# The messagebus-contracts-envelope distribution contributes
# ``messagebus/envelope/v1/`` (generated protobuf bindings) as an implicit
# PEP 420 namespace package -- deliberately with NO __init__.py anywhere
# under its own ``messagebus/`` tree (see that distribution's
# pyproject.toml) -- specifically so it can coexist with a regular
# ``messagebus`` package like this one instead of claiming the whole
# top-level name for itself.
#
# Left alone, that is not enough: Python's import system resolves a
# *regular* package's __path__ from exactly the one directory it was found
# in and does NOT automatically go on to merge in namespace-package
# portions of the same name found elsewhere on sys.path (regular-package
# resolution short-circuits that merge, by design -- this is not a bug,
# and is the exact reason this relocation/precondition step exists: see
# ``messagebus.codec``'s module docstring for the C1 envelope.py naming
# collision this whole mechanism grew out of). Without the explicit
# ``pkgutil.extend_path`` call below, `import messagebus.envelope.v1` would
# fail with `ModuleNotFoundError: No module named 'messagebus.envelope'`
# even with both distributions correctly installed side by side.
#
# ``pkgutil.extend_path`` is the standard library's own, long-established
# mechanism for exactly this shape of problem (a real package that also
# wants to absorb sibling-distribution namespace-package portions sharing
# its name) -- it scans every sys.path entry for a ``messagebus/``
# directory not already in ``__path__`` and appends it. This one line MUST
# run before anything below imports a ``messagebus.envelope.*`` (or any
# other sibling-namespace, e.g. a future ``messagebus.messages.*``) name,
# which is why it is the very first statement in this module.
import pkgutil

__path__ = pkgutil.extend_path(__path__, __name__)

from messagebus.codec import decode, encode  # noqa: E402
from messagebus.connection import Connection  # noqa: E402
from messagebus.consumer import (  # noqa: E402
    FAILURE_REASON_DECODE_ERROR,
    FAILURE_REASON_MAX_RETRIES_EXCEEDED,
    FAILURE_REASON_PAYLOAD_DECODE_ERROR,
    FAILURE_REASON_REPLY_UNDELIVERABLE,
    FAILURE_REASON_RPC_TIMEOUT,
    FAILURE_REASON_UNREGISTERED_MESSAGE_TYPE,
    Consumer,
)
from messagebus.errors import EnvelopeDecodeError, EnvelopeError, PoisonMessageError  # noqa: E402
from messagebus.message import DeadLetter, DeadLetterEvent, Message  # noqa: E402
from messagebus.publisher import Publisher  # noqa: E402
from messagebus.registry import Handler, HandlerRegistry  # noqa: E402

__all__ = [
    "FAILURE_REASON_DECODE_ERROR",
    "FAILURE_REASON_MAX_RETRIES_EXCEEDED",
    "FAILURE_REASON_PAYLOAD_DECODE_ERROR",
    "FAILURE_REASON_REPLY_UNDELIVERABLE",
    "FAILURE_REASON_RPC_TIMEOUT",
    "FAILURE_REASON_UNREGISTERED_MESSAGE_TYPE",
    "Connection",
    "Consumer",
    "DeadLetter",
    "DeadLetterEvent",
    "EnvelopeDecodeError",
    "EnvelopeError",
    "Handler",
    "HandlerRegistry",
    "Message",
    "PoisonMessageError",
    "Publisher",
    "decode",
    "encode",
]
