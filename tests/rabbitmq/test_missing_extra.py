"""Tests that using the "rabbitmq" provider without its optional aio-pika
dependency installed produces one clear, typed, actionable error -- never a
bare/unguarded ImportError several frames deep in some submodule.

aio-pika genuinely IS installed in this project's dev environment (it is
part of the ``messagebus[rabbitmq]`` extra that ``dev`` depends on -- see
pyproject.toml), so "not installed" is simulated rather than tested against
a real absent package: ``sys.modules["aio_pika"] = None`` is the standard,
sanctioned way to make Python's import system raise ImportError for a
module exactly as if it had never been installed (see the import system's
own handling of ``None`` sentinels in ``sys.modules``), without needing a
second, aio-pika-less virtualenv.

``messagebus.rabbitmq.errors`` itself never imports aio_pika, so it is
deliberately left out of the eviction below: capturing
``RabbitMQExtraNotInstalledError`` before evicting anything, then reusing
that same class object for the ``pytest.raises`` check, proves the
re-triggered package import raises the SAME exception type a normal
``except RabbitMQExtraNotInstalledError`` guard at the real call site would
catch (evicting it too would make Python recreate the class as a distinct
object on reimport, which would defeat that check).
"""

from __future__ import annotations

import importlib
import sys
from collections.abc import Iterator

import pytest

from messagebus.rabbitmq.errors import RabbitMQExtraNotInstalledError


@pytest.fixture
def aio_pika_uninstalled(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Simulates aio-pika not being installed for the duration of the test,
    forcing every ``messagebus.rabbitmq.*`` submodule that transitively
    imports it to be re-executed from scratch (rather than served from
    ``sys.modules``'s cache) the next time ``messagebus.rabbitmq`` is
    imported."""
    evicted = {
        name: module
        for name, module in list(sys.modules.items())
        if (name == "messagebus.rabbitmq" or name.startswith("messagebus.rabbitmq."))
        and name != "messagebus.rabbitmq.errors"
    }
    for name in evicted:
        del sys.modules[name]

    monkeypatch.setitem(sys.modules, "aio_pika", None)

    yield

    for name, module in evicted.items():
        sys.modules[name] = module


def test_importing_rabbitmq_without_aio_pika_raises_actionable_error(
    aio_pika_uninstalled: None,
) -> None:
    with pytest.raises(RabbitMQExtraNotInstalledError) as excinfo:
        importlib.import_module("messagebus.rabbitmq")

    message = str(excinfo.value)
    assert "aio-pika" in message
    assert "messagebus[rabbitmq]" in message
    assert isinstance(excinfo.value.__cause__, ImportError)


def test_rabbitmq_extra_not_installed_error_is_an_import_error() -> None:
    assert issubclass(RabbitMQExtraNotInstalledError, ImportError)
