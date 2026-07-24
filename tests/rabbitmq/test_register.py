"""Tests for messagebus.rabbitmq.register: wiring the "rabbitmq" provider
into messagebus.factory's generic registry.

No live broker required: build()/register() never dial (they construct an
unconnected RabbitMQConnection), exactly mirroring the Go adapter's
build()'s "no I/O" contract.
"""

from __future__ import annotations

from datetime import timedelta

import pytest

from messagebus.connection import Connection
from messagebus.consumer import Consumer
from messagebus.factory import ProviderConfig, Registry, UnknownProviderError
from messagebus.publisher import Publisher
from messagebus.rabbitmq.config import Config
from messagebus.rabbitmq.connection import RabbitMQConnection
from messagebus.rabbitmq.register import PROVIDER_NAME, _config_from_options, build, register


def test_provider_name_is_lowercase_rabbitmq() -> None:
    assert PROVIDER_NAME == "rabbitmq"


def test_build_returns_working_unconnected_abstractions() -> None:
    conn, pub, con = build({"url": "amqp://guest:guest@localhost:5672/"})

    assert isinstance(conn, Connection)
    assert isinstance(pub, Publisher)
    assert isinstance(con, Consumer)
    assert isinstance(conn, RabbitMQConnection)


@pytest.mark.asyncio
async def test_build_does_not_connect() -> None:
    conn, _pub, _con = build({"url": "amqp://guest:guest@localhost:5672/"})

    # build() performs no I/O -- mirrors the Go adapter's build()/New()
    # "MUST NOT itself perform I/O" contract. The caller remains
    # responsible for awaiting connect().
    assert await conn.is_connected() is False


def test_build_missing_url_errors_clearly_not_bare_exception() -> None:
    with pytest.raises(ValueError, match="url"):
        build({})


def test_register_wires_rabbitmq_into_a_registry() -> None:
    registry = Registry()
    register(registry=registry)

    conn, pub, con = registry.create(
        ProviderConfig(provider=PROVIDER_NAME, options={"url": "amqp://guest:guest@localhost/"})
    )

    assert isinstance(conn, Connection)
    assert isinstance(pub, Publisher)
    assert isinstance(con, Consumer)


def test_register_against_default_registry_resolves_via_create_message_bus() -> None:
    from messagebus.factory import create_message_bus

    register()  # against the shared default_registry.

    conn, pub, con = create_message_bus(
        ProviderConfig(provider=PROVIDER_NAME, options={"url": "amqp://guest:guest@localhost/"})
    )

    assert isinstance(conn, Connection)
    assert isinstance(pub, Publisher)
    assert isinstance(con, Consumer)


def test_unregistered_provider_name_on_isolated_registry_errors_clearly() -> None:
    registry = Registry()  # deliberately empty: register() was never called on it.

    with pytest.raises(UnknownProviderError):
        registry.create(ProviderConfig(provider=PROVIDER_NAME, options={"url": "amqp://x"}))


class TestConfigFromOptions:
    """Mirrors the Go adapter's TestConfigFromOptions table test."""

    def test_url_only_yields_zero_value_tunables(self) -> None:
        cfg = _config_from_options({"url": "amqp://guest:guest@localhost:5672/"})

        assert cfg == Config(url="amqp://guest:guest@localhost:5672/")

    def test_all_keys_int_values(self) -> None:
        cfg = _config_from_options(
            {
                "url": "amqp://x",
                "retry_ttls_ms": [10000, 20000],
                "reconnect_delay_ms": 3000,
                "prefetch": 32,
            }
        )

        assert cfg == Config(
            url="amqp://x",
            retry_ttls=(timedelta(seconds=10), timedelta(seconds=20)),
            reconnect_delay=timedelta(seconds=3),
            prefetch=32,
        )

    def test_all_keys_float_values_as_decoded_from_json(self) -> None:
        cfg = _config_from_options(
            {
                "url": "amqp://x",
                "retry_ttls_ms": [10000.0, 20000.0],
                "reconnect_delay_ms": 3000.0,
                "prefetch": 32.0,
            }
        )

        assert cfg == Config(
            url="amqp://x",
            retry_ttls=(timedelta(seconds=10), timedelta(seconds=20)),
            reconnect_delay=timedelta(seconds=3),
            prefetch=32,
        )

    def test_retry_ttls_ms_not_a_list_raises(self) -> None:
        with pytest.raises(ValueError, match="retry_ttls_ms"):
            _config_from_options({"url": "amqp://x", "retry_ttls_ms": 10000})

    def test_missing_url_raises(self) -> None:
        with pytest.raises(ValueError, match="url"):
            _config_from_options({})

    def test_empty_url_raises(self) -> None:
        with pytest.raises(ValueError, match="url"):
            _config_from_options({"url": ""})

    def test_wrong_type_url_raises(self) -> None:
        with pytest.raises(ValueError, match="url"):
            _config_from_options({"url": 123})

    def test_wrong_type_retry_ttls_ms_element_raises(self) -> None:
        with pytest.raises(ValueError, match="retry_ttls_ms"):
            _config_from_options({"url": "amqp://x", "retry_ttls_ms": ["not-a-number"]})

    def test_wrong_type_reconnect_delay_ms_raises(self) -> None:
        with pytest.raises(ValueError, match="reconnect_delay_ms"):
            _config_from_options({"url": "amqp://x", "reconnect_delay_ms": "not-a-number"})

    def test_wrong_type_prefetch_raises(self) -> None:
        with pytest.raises(ValueError, match="prefetch"):
            _config_from_options({"url": "amqp://x", "prefetch": "not-a-number"})

    def test_bool_is_rejected_for_numeric_keys(self) -> None:
        with pytest.raises(ValueError, match="prefetch"):
            _config_from_options({"url": "amqp://x", "prefetch": True})

    def test_unrecognized_keys_are_ignored(self) -> None:
        cfg = _config_from_options(
            {"url": "amqp://x", "some_other_provider_setting": "irrelevant"}
        )

        assert cfg == Config(url="amqp://x")
