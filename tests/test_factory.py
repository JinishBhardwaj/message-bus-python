"""Tests for messagebus.factory: the generic, provider-agnostic
Connection/Publisher/Consumer registry.

These tests never import messagebus.rabbitmq (or any other provider
adapter) -- proving this module's DIP contract structurally, not just by
docstring assertion: a "fake" provider built entirely from local,
duck-typed doubles (mirroring tests/test_protocols.py's Fake* classes) is
enough to exercise register/create end to end.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

import pytest

from messagebus.connection import Connection
from messagebus.consumer import Consumer
from messagebus.factory import (
    ProviderConfig,
    Registry,
    UnknownProviderError,
    create_message_bus,
    is_unknown_provider,
    register,
)
from messagebus.message import Message
from messagebus.publisher import Publisher
from messagebus.registry import HandlerRegistry


class _FakeConnection:
    async def connect(self) -> None: ...

    async def close(self) -> None: ...

    async def is_connected(self) -> bool:
        return True


class _FakePublisher:
    async def publish(self, routing_key: str, message: Message) -> None: ...

    async def close(self) -> None: ...


class _FakeConsumer:
    async def consume(
        self,
        sources: Sequence[str],
        registry: HandlerRegistry,
        *,
        max_retries: int = 5,
    ) -> None: ...

    async def close(self) -> None: ...


def _fake_builder(options: Mapping[str, Any]) -> tuple[Connection, Publisher, Consumer]:
    if options.get("fail"):
        raise RuntimeError("fake: deliberate builder failure")
    return _FakeConnection(), _FakePublisher(), _FakeConsumer()


def test_registry_create_known_provider_resolves_to_working_abstractions() -> None:
    registry = Registry()
    registry.register("fake", _fake_builder)

    conn, pub, con = registry.create(ProviderConfig(provider="fake", options={"k": "v"}))

    assert isinstance(conn, Connection)
    assert isinstance(pub, Publisher)
    assert isinstance(con, Consumer)


def test_registry_create_unknown_provider_errors_clearly_not_bare_exception() -> None:
    registry = Registry()
    registry.register("fake", _fake_builder)

    with pytest.raises(UnknownProviderError) as excinfo:
        registry.create(ProviderConfig(provider="does-not-exist"))

    assert excinfo.value.provider == "does-not-exist"
    assert "does-not-exist" in str(excinfo.value)


def test_registry_create_unknown_provider_default_options() -> None:
    registry = Registry()
    # An empty registry: never registered anything at all.
    with pytest.raises(UnknownProviderError):
        registry.create(ProviderConfig(provider="anything"))


def test_registry_create_propagates_builder_error() -> None:
    registry = Registry()
    registry.register("fake", _fake_builder)

    with pytest.raises(RuntimeError, match="deliberate builder failure"):
        registry.create(ProviderConfig(provider="fake", options={"fail": True}))


def test_registry_register_replaces_previous_registration() -> None:
    registry = Registry()
    call_count = 0

    def counting_builder(options: Mapping[str, Any]) -> tuple[Connection, Publisher, Consumer]:
        nonlocal call_count
        call_count += 1
        return _fake_builder(options)

    registry.register("fake", counting_builder)
    registry.register("fake", _fake_builder)  # replaces; counting_builder must never run.

    registry.create(ProviderConfig(provider="fake"))

    assert call_count == 0


def test_provider_config_options_default_is_independent_empty_mapping() -> None:
    a = ProviderConfig(provider="fake")
    b = ProviderConfig(provider="fake")

    assert a.options == {}
    assert a.options is not b.options


def test_module_level_register_and_create_message_bus_use_default_registry() -> None:
    # A provider name unlikely to collide with any real adapter's own
    # registration (e.g. "rabbitmq"), to test the shared default_registry
    # specifically without depending on test execution order.
    provider = "factory-test-fake-provider"
    register(provider, _fake_builder)

    conn, pub, con = create_message_bus(ProviderConfig(provider=provider))

    assert isinstance(conn, Connection)
    assert isinstance(pub, Publisher)
    assert isinstance(con, Consumer)


def test_is_unknown_provider_true_for_unknown_provider_error() -> None:
    registry = Registry()
    try:
        registry.create(ProviderConfig(provider="does-not-exist"))
    except UnknownProviderError as exc:
        assert is_unknown_provider(exc) == "does-not-exist"
    else:
        pytest.fail("expected UnknownProviderError")


def test_is_unknown_provider_true_when_wrapped_via_cause() -> None:
    registry = Registry()
    try:
        try:
            registry.create(ProviderConfig(provider="does-not-exist"))
        except UnknownProviderError as exc:
            raise RuntimeError("wrapped") from exc
    except RuntimeError as wrapped:
        assert is_unknown_provider(wrapped) == "does-not-exist"


def test_is_unknown_provider_false_for_other_errors() -> None:
    assert is_unknown_provider(RuntimeError("some other error")) is None
    assert is_unknown_provider(None) is None
