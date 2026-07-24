"""Adapter-local error types for the RabbitMQ adapter.

Mirrors the Go adapter's ``bus/rabbitmq/errors.go``.
"""

from __future__ import annotations


class NotConnectedError(Exception):
    """Raised by operations that require a live connection when ``connect``
    has never been called, or when the connection has dropped and an
    automatic reconnect is currently in progress.

    Callers of this package's ``Publisher``/``Consumer`` should not usually
    see this error for a transient drop-and-recover cycle -- aio-pika's
    "robust" connection/channel machinery retries internally against it --
    but it is raised for the narrow window before ``connect`` has ever
    succeeded.
    """


class ClosedError(Exception):
    """Raised by operations attempted after ``close`` has been called on
    the owning connection.

    Unlike ``NotConnectedError``, this is never retried internally:
    ``close`` is a deliberate, permanent shutdown, and callers must return
    promptly once it has happened (mirrors ``messagebus.connection``'s
    ``close``... "MUST return promptly" contract).
    """


class RabbitMQExtraNotInstalledError(ImportError):
    """Raised when this adapter package is used without its optional
    ``aio-pika`` dependency installed.

    ``messagebus.rabbitmq.__init__`` probes for ``aio_pika`` before
    importing any of this package's ``aio_pika``-backed submodules
    (``config``, ``connection``, ``consumer``, ``publisher``, ``topology``,
    and this package's own ``factory``/``register``) and raises this error,
    chained via ``from exc``, instead of letting a bare
    ``ModuleNotFoundError: No module named 'aio_pika'`` propagate
    unexplained from deep inside one of those submodules. Subclassing
    ``ImportError`` keeps it catchable by any existing ``except
    ImportError`` guard while still being a distinct, documented, typed
    exception with an actionable remedy.

    Install the optional extra with ``pip install "messagebus[rabbitmq]"``
    (or ``pip install aio-pika`` directly) to resolve.
    """

    def __init__(self) -> None:
        super().__init__(
            "messagebus.rabbitmq requires the optional 'aio-pika' dependency, "
            "which is not installed. Install it with `pip install "
            '"messagebus[rabbitmq]"` (or `pip install aio-pika` directly).'
        )
