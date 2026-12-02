"""Unit tests for job 1's pure logic. No Kafka, no JVM."""

import json

import pytest
from trade_count_1m import (
    CountTrades,
    check_parallelism,
    dq_record,
    parse_trade,
    window_record,
)

# 2026-11-13T14:45:50.629Z
TS_MS = 1794581150629


def trade(**overrides: object) -> str:
    msg = {
        "event_type": "t",
        "symbol": "MSFT",
        "price": 510.1,
        "size": 100,
        "timestamp": "2026-11-13T14:45:50.6298733Z",
        "conditions": ["@"],
    }
    msg.update(overrides)
    return json.dumps(msg)


def test_parse_valid_trade_keeps_milliseconds() -> None:
    assert parse_trade(trade()) == ("MSFT", TS_MS, False)


def test_parse_nanosecond_timestamp() -> None:
    assert parse_trade(trade(timestamp="2026-11-13T14:45:50.629873312Z")) == ("MSFT", TS_MS, False)


def test_parse_whole_second_timestamp() -> None:
    assert parse_trade(trade(timestamp="2026-11-13T14:45:50Z")) == ("MSFT", TS_MS - 629, False)


def test_parse_rejects_invalid_json() -> None:
    assert parse_trade("{not json") is None


def test_parse_rejects_missing_fields() -> None:
    assert parse_trade(json.dumps({"symbol": "MSFT"})) is None
    assert parse_trade(json.dumps({"timestamp": "2026-11-13T14:45:50Z"})) is None


def test_parse_rejects_bad_values() -> None:
    assert parse_trade(trade(symbol="")) is None
    assert parse_trade(trade(symbol=None)) is None
    assert parse_trade(trade(timestamp="yesterday")) is None
    assert parse_trade(trade(timestamp=None)) is None


def test_parse_extended_hours_condition() -> None:
    assert parse_trade(trade(conditions=["@", "T"])) == ("MSFT", TS_MS, True)
    assert parse_trade(trade(conditions=["@", "I"])) == ("MSFT", TS_MS, False)


def test_parse_missing_or_null_conditions_are_regular() -> None:
    assert parse_trade(trade(conditions=None)) == ("MSFT", TS_MS, False)
    msg = json.loads(trade())
    del msg["conditions"]
    assert parse_trade(json.dumps(msg)) == ("MSFT", TS_MS, False)


def test_parse_rejects_non_list_conditions() -> None:
    assert parse_trade(trade(conditions="T")) is None


def test_parse_rejects_timestamp_without_timezone() -> None:
    # Without a zone, the epoch value would depend on the machine's local time.
    assert parse_trade(trade(timestamp="2026-11-13T14:45:50")) is None


def test_count_trades_is_incremental_and_mergeable() -> None:
    agg = CountTrades()
    acc = agg.create_accumulator()
    for extended in (False, True, False):
        acc = agg.add(("MSFT", TS_MS, extended), acc)
    assert agg.get_result(acc) == (3, 1)
    assert agg.merge(acc, (2, 2)) == (5, 3)


def test_window_record_shape() -> None:
    start = 1794581100000  # 14:45:00Z
    record = json.loads(window_record("MSFT", start, start + 60_000, 412, 7))
    assert record == {
        "symbol": "MSFT",
        "window_start": "2026-11-13T14:45:00Z",
        "window_end": "2026-11-13T14:46:00Z",
        "trade_count": 412,
        "extended_hours": 7,
    }


def test_dq_record_late_trade() -> None:
    assert json.loads(dq_record("late", TS_MS, symbol="MSFT")) == {
        "kind": "late",
        "symbol": "MSFT",
        "time": "2026-11-13T14:45:50.629Z",
        "window_start": "2026-11-13T14:45:00Z",
        "raw": None,
    }


def test_dq_record_malformed_keeps_truncated_raw() -> None:
    record = json.loads(dq_record("malformed", TS_MS, raw="x" * 2000))
    assert record["symbol"] is None
    assert record["window_start"] == "2026-11-13T14:45:00Z"
    assert record["raw"] == "x" * 500


def test_check_parallelism_accepts_one_subtask_per_partition() -> None:
    check_parallelism(3, 3)


@pytest.mark.parametrize(("parallelism", "partitions"), [(1, 3), (3, 4), (4, 3)])
def test_check_parallelism_rejects_mismatch(parallelism: int, partitions: int) -> None:
    with pytest.raises(ValueError, match=f"--parallelism {partitions}"):
        check_parallelism(parallelism, partitions)
