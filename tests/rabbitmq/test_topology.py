"""Tests for messagebus.rabbitmq.topology: naming, fixed constants, and the
exact args declare_source_topology sends to the channel under the tiered-
retry topology.

No live broker required: declare_source_topology is exercised against a
fake channel double that records calls and hands back fake queue doubles,
mirroring the Go side's topology_test.go.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any, cast

import pytest
from aio_pika import ExchangeType
from aio_pika.abc import AbstractChannel

from messagebus.rabbitmq.topology import (
    DEFAULT_RETRY_STAGE_TTLS,
    DLX_EXCHANGE,
    DLX_EXCHANGE_TYPE,
    HEADER_FAILURE_REASON,
    MAIN_EXCHANGE,
    MAIN_EXCHANGE_TYPE,
    PARKING_QUEUE_SUFFIX,
    RETRY_QUEUE_SUFFIX,
    declare_source_topology,
    parking_queue_name,
    parking_routing_key,
    parse_retry_stage,
    retry_stage_queue_name,
    retry_stage_routing_key,
)

SOURCE = "orders.created"


def test_queue_and_routing_key_naming() -> None:
    assert retry_stage_queue_name(SOURCE, 1) == "orders.created.retry.1"
    assert retry_stage_queue_name(SOURCE, 2) == "orders.created.retry.2"
    assert parking_queue_name(SOURCE) == "orders.created.parking"
    # Routing keys are always identical to the corresponding queue name --
    # this package deliberately never distinguishes the two.
    assert retry_stage_routing_key(SOURCE, 1) == retry_stage_queue_name(SOURCE, 1)
    assert parking_routing_key(SOURCE) == parking_queue_name(SOURCE)


def test_fixed_topology_constants_are_stable() -> None:
    # These exact literal values are the wire contract a second language
    # binding (the Go adapter) must hardcode independently. This test
    # exists purely as a tripwire: changing any of these values is a
    # breaking, cross-language change and must never happen silently as a
    # refactor/typo.
    assert MAIN_EXCHANGE == "bus.topic"
    assert MAIN_EXCHANGE_TYPE == ExchangeType.TOPIC
    assert DLX_EXCHANGE == "bus.dlx"
    assert DLX_EXCHANGE_TYPE == ExchangeType.TOPIC
    assert RETRY_QUEUE_SUFFIX == ".retry"
    assert PARKING_QUEUE_SUFFIX == ".parking"
    assert HEADER_FAILURE_REASON == "x-bus-failure-reason"
    expected_ttls = (timedelta(minutes=5), timedelta(hours=1), timedelta(hours=6))
    assert expected_ttls == DEFAULT_RETRY_STAGE_TTLS


class TestParseRetryStage:
    def test_matching_stage_one(self) -> None:
        assert parse_retry_stage("orders.created.retry.1", SOURCE) == 1

    def test_matching_stage_two(self) -> None:
        assert parse_retry_stage("orders.created.retry.2", SOURCE) == 2

    def test_non_matching_source_prefix(self) -> None:
        assert parse_retry_stage("shipments.created.retry.1", SOURCE) is None

    def test_main_queue_itself_does_not_match(self) -> None:
        assert parse_retry_stage(SOURCE, SOURCE) is None

    def test_parking_queue_does_not_match(self) -> None:
        assert parse_retry_stage("orders.created.parking", SOURCE) is None

    def test_non_numeric_suffix_does_not_match(self) -> None:
        assert parse_retry_stage("orders.created.retry.abc", SOURCE) is None

    def test_zero_stage_does_not_match(self) -> None:
        assert parse_retry_stage("orders.created.retry.0", SOURCE) is None


class _FakeQueue:
    def __init__(self, name: str) -> None:
        self.name = name
        self.bound: list[tuple[str, str]] = []

    async def bind(self, exchange: str, routing_key: str, **_: Any) -> None:
        self.bound.append((exchange, routing_key))


class _FakeChannel:
    """Records every declare_queue call's exact arguments, mirroring what a
    real aio_pika.abc.AbstractChannel would receive."""

    def __init__(self) -> None:
        self.declared: list[dict[str, Any]] = []
        self._queues: dict[str, _FakeQueue] = {}

    async def declare_queue(
        self, name: str, *, durable: bool = False, arguments: dict[str, Any] | None = None
    ) -> _FakeQueue:
        self.declared.append({"name": name, "durable": durable, "arguments": arguments})
        queue = _FakeQueue(name)
        self._queues[name] = queue
        return queue


@pytest.mark.asyncio
async def test_declare_source_topology_main_queue_has_no_dead_letter_args() -> None:
    channel = _FakeChannel()

    main_queue, _retry_queues, _parking = await declare_source_topology(
        cast(AbstractChannel, channel),
        SOURCE,
        DEFAULT_RETRY_STAGE_TTLS,
    )

    main_decl = channel.declared[0]
    assert main_decl["name"] == SOURCE
    assert main_decl["durable"] is True
    # Cycle-2: the main queue carries NO dead-letter arguments at all --
    # stage escalation is adapter-driven (manual publish), not a native
    # per-queue dead-letter target, since a queue's DLX args cannot vary
    # per message. See topology.py's module docstring.
    assert main_decl["arguments"] is None
    assert cast(_FakeQueue, main_queue).bound == [(MAIN_EXCHANGE, SOURCE)]


@pytest.mark.asyncio
async def test_declare_source_topology_declares_one_queue_per_stage() -> None:
    channel = _FakeChannel()

    _main, retry_queues, _parking = await declare_source_topology(
        cast(AbstractChannel, channel),
        SOURCE,
        DEFAULT_RETRY_STAGE_TTLS,
    )

    assert len(retry_queues) == len(DEFAULT_RETRY_STAGE_TTLS) == 3

    for index, ttl in enumerate(DEFAULT_RETRY_STAGE_TTLS):
        stage = index + 1
        # main queue is declared[0], parking is declared[-1]; retry stages
        # are declared in between, in ascending stage order.
        decl = channel.declared[1 + index]
        assert decl["name"] == f"orders.created.retry.{stage}"
        assert decl["durable"] is True
        assert decl["arguments"] == {
            "x-dead-letter-exchange": MAIN_EXCHANGE,
            "x-dead-letter-routing-key": SOURCE,
            "x-message-ttl": int(ttl / timedelta(milliseconds=1)),
        }
        bound = cast(_FakeQueue, retry_queues[index]).bound
        assert bound == [(DLX_EXCHANGE, f"orders.created.retry.{stage}")]


@pytest.mark.asyncio
async def test_declare_source_topology_parking_queue_args() -> None:
    channel = _FakeChannel()

    _main, retry_queues, parking_queue = await declare_source_topology(
        cast(AbstractChannel, channel),
        SOURCE,
        DEFAULT_RETRY_STAGE_TTLS,
    )

    parking_decl = channel.declared[1 + len(retry_queues)]
    assert parking_decl["name"] == "orders.created.parking"
    assert parking_decl["durable"] is True
    assert parking_decl["arguments"] is None
    assert cast(_FakeQueue, parking_queue).bound == [(DLX_EXCHANGE, "orders.created.parking")]


@pytest.mark.asyncio
async def test_declare_source_topology_custom_stage_count_and_ttls() -> None:
    channel = _FakeChannel()
    custom_ttls = (timedelta(seconds=1), timedelta(seconds=2))

    _main, retry_queues, _parking = await declare_source_topology(
        cast(AbstractChannel, channel), SOURCE, custom_ttls
    )

    assert len(retry_queues) == 2
    assert channel.declared[1]["arguments"]["x-message-ttl"] == 1000
    assert channel.declared[2]["arguments"]["x-message-ttl"] == 2000


@pytest.mark.asyncio
async def test_declare_source_topology_zero_stages_declares_no_retry_queues() -> None:
    channel = _FakeChannel()

    _main, retry_queues, parking_queue = await declare_source_topology(
        cast(AbstractChannel, channel), SOURCE, ()
    )

    assert retry_queues == ()
    # main, then straight to parking -- no retry-stage queues declared.
    assert len(channel.declared) == 2
    assert channel.declared[1]["name"] == "orders.created.parking"
