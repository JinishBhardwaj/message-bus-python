"""Tests for messagebus.rabbitmq.config.Config.with_defaults()."""

from __future__ import annotations

from datetime import timedelta

from messagebus.rabbitmq.config import DEFAULT_PREFETCH, DEFAULT_RECONNECT_DELAY, Config
from messagebus.rabbitmq.topology import DEFAULT_RETRY_STAGE_TTLS


def test_with_defaults_fills_every_unset_field() -> None:
    cfg = Config(url="amqp://guest:guest@localhost/").with_defaults()

    assert cfg.url == "amqp://guest:guest@localhost/"
    assert cfg.retry_ttls == DEFAULT_RETRY_STAGE_TTLS
    assert cfg.reconnect_delay == DEFAULT_RECONNECT_DELAY
    assert cfg.prefetch == DEFAULT_PREFETCH


def test_with_defaults_preserves_explicit_overrides() -> None:
    custom_ttls = (timedelta(seconds=1), timedelta(seconds=2))
    cfg = Config(
        url="amqp://guest:guest@localhost/",
        retry_ttls=custom_ttls,
        reconnect_delay=timedelta(seconds=1),
        prefetch=4,
    ).with_defaults()

    assert cfg.retry_ttls == custom_ttls
    assert cfg.reconnect_delay == timedelta(seconds=1)
    assert cfg.prefetch == 4


def test_with_defaults_treats_none_and_empty_tuple_as_unset() -> None:
    cfg_none = Config(url="amqp://guest:guest@localhost/", retry_ttls=None).with_defaults()
    cfg_empty = Config(url="amqp://guest:guest@localhost/", retry_ttls=()).with_defaults()

    assert cfg_none.retry_ttls == DEFAULT_RETRY_STAGE_TTLS
    assert cfg_empty.retry_ttls == DEFAULT_RETRY_STAGE_TTLS


def test_with_defaults_treats_non_positive_reconnect_and_prefetch_as_unset() -> None:
    cfg = Config(
        url="amqp://guest:guest@localhost/",
        reconnect_delay=timedelta(seconds=-1),
        prefetch=0,
    ).with_defaults()

    assert cfg.reconnect_delay == DEFAULT_RECONNECT_DELAY
    assert cfg.prefetch == DEFAULT_PREFETCH


def test_with_defaults_is_idempotent() -> None:
    cfg = Config(url="amqp://guest:guest@localhost/").with_defaults()
    cfg_again = cfg.with_defaults()
    assert cfg == cfg_again
