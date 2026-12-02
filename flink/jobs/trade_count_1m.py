"""Job 1: trades per symbol per 1-minute event-time window. Design: docs/flink-design.md.

    trades.raw -> parse -> event time + watermarks -> key_by(symbol)
      -> 1-min tumbling window -> count (all, extended-hours)
      -> metrics.trade_count_1m (or stdout)
    side outputs: malformed records, late trades -> metrics.data_quality (§4.10)

Live:    uv run python jobs/trade_count_1m.py --from latest --sink kafka
Replay:  uv run python jobs/trade_count_1m.py --from 2026-11-13T14:45:00+00:00 \\
             --until 2026-11-13T21:55:00+00:00 --sink print
"""

from __future__ import annotations

import argparse
import json
import os
from collections.abc import Iterable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from confluent_kafka.admin import AdminClient
from dotenv import load_dotenv
from pyflink.common import Configuration, Duration, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.time import Time
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import OutputTag, StreamExecutionEnvironment
from pyflink.datastream.connectors.base import DeliveryGuarantee
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.functions import (
    AggregateFunction,
    ProcessFunction,
    ProcessWindowFunction,
)
from pyflink.datastream.window import TimeWindow, TumblingEventTimeWindows

FLINK_DIR = Path(__file__).resolve().parent.parent
CONNECTOR_JAR = FLINK_DIR / "jars" / "flink-sql-connector-kafka-5.0.0-2.2.jar"
CHECKPOINT_DIR = FLINK_DIR / "checkpoints"

SOURCE_TOPIC = "trades.raw"
SINK_TOPIC = "metrics.trade_count_1m"
DQ_TOPIC = "metrics.data_quality"
GROUP_ID = "flink-trade-count-1m"

# One source subtask per trades.raw partition, so watermarks are per partition
# (PyFlink generates them after the source; see design §4.4).
PARALLELISM = 3
# Plain ints, not Duration: building a Duration starts the JVM, and the unit
# tests import this module without Java.
OUT_OF_ORDERNESS_SEC = 2  # measured max 51 ms on Nov 13 (§4.4)
IDLENESS_SEC = 30  # partition 2 is always empty
CHECKPOINT_INTERVAL_MS = 30_000

PLAIN_LOGIN_MODULE = (
    "org.apache.flink.kafka.shaded.org.apache.kafka.common.security.plain.PlainLoginModule"
)

# (symbol, event time ms, extended hours)
TRADE_TYPE = Types.TUPLE([Types.STRING(), Types.LONG(), Types.BOOLEAN()])
ACC_TYPE = Types.TUPLE([Types.LONG(), Types.LONG()])  # (all trades, extended-hours)
MALFORMED = OutputTag("malformed", Types.STRING())  # a data-quality record (JSON)
# Not TRADE_TYPE: PyFlink 2.2.1 OutputTag pickling clears the Java type of the
# tag itself but not of a tuple's field types, so a tuple-typed tag fails with
# "cannot pickle '_thread.RLock'". A pickled type carries the tuple as-is.
LATE = OutputTag("late", Types.PICKLED_BYTE_ARRAY())
WINDOW_MS = 60_000
EXTENDED_HOURS = "T"  # Alpaca/IEX trade condition for extended-hours trades
MAX_RAW_CHARS = 500  # of a malformed record kept in metrics.data_quality


# --- Pure functions (unit-tested without Flink) ------------------------------


def parse_trade(raw: str) -> tuple[str, int, bool] | None:
    """Return (symbol, event time in epoch ms, extended hours), or None if unusable.

    Event time is the trade's own exchange timestamp, e.g.
    "2026-11-13T14:45:50.6298733Z". Python keeps microseconds and drops the
    rest; we keep milliseconds. Extended hours means `conditions` includes "T";
    missing or null conditions count as none (§4.10).
    """
    try:
        msg = json.loads(raw)
        symbol = msg["symbol"]
        ts = datetime.fromisoformat(msg["timestamp"])
        conditions = msg.get("conditions") or []
    except (ValueError, TypeError, KeyError):
        return None
    if not isinstance(symbol, str) or not symbol or ts.tzinfo is None:
        return None
    if not isinstance(conditions, list):
        return None
    return symbol, int(ts.timestamp() * 1000), EXTENDED_HOURS in conditions


def check_parallelism(parallelism: int, partitions: int) -> None:
    """Refuse to run unless each source subtask reads exactly one partition.

    Watermarks are generated after the source (§4.4), so a subtask that reads
    several partitions keeps one watermark for all of them, and trades from the
    partition read later are dropped as late. The job still exits 0.
    """
    if parallelism != partitions:
        raise ValueError(
            f"parallelism {parallelism} != {partitions} partitions in {SOURCE_TOPIC}; "
            f"one subtask must read one partition (design §4.4). "
            f"Run with --parallelism {partitions}."
        )


def iso_ms(epoch_ms: int) -> str:
    return datetime.fromtimestamp(epoch_ms / 1000, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def iso_millis(epoch_ms: int) -> str:
    seconds = datetime.fromtimestamp(epoch_ms // 1000, UTC).strftime("%Y-%m-%dT%H:%M:%S")
    return f"{seconds}.{epoch_ms % 1000:03d}Z"


def dq_record(kind: str, time_ms: int, symbol: str | None = None, raw: str | None = None) -> str:
    """JSON value for one late or malformed trade in metrics.data_quality (§4.10)."""
    return json.dumps(
        {
            "kind": kind,
            "symbol": symbol,
            "time": iso_millis(time_ms),
            "window_start": iso_ms(time_ms - time_ms % WINDOW_MS),
            "raw": None if raw is None else raw[:MAX_RAW_CHARS],
        }
    )


def window_record(symbol: str, start_ms: int, end_ms: int, count: int, extended: int) -> str:
    """JSON value written for one fired window (design §4.8)."""
    return json.dumps(
        {
            "symbol": symbol,
            "window_start": iso_ms(start_ms),
            "window_end": iso_ms(end_ms),
            "trade_count": count,
            "extended_hours": extended,
        }
    )


# --- Flink functions ---------------------------------------------------------


class ParseTrade(ProcessFunction):
    """Parse JSON; unusable records go to the MALFORMED side output, never crash."""

    def process_element(self, value: str, ctx: ProcessFunction.Context) -> Iterator[Any]:
        trade = parse_trade(value)
        if trade is None:
            # Kafka record timestamp: the record itself may have no usable time.
            yield MALFORMED, dq_record("malformed", ctx.timestamp() or 0, raw=value)
        else:
            yield trade


class TradeTime(TimestampAssigner):
    def extract_timestamp(self, value: tuple[str, int, bool], record_timestamp: int) -> int:
        return value[1]


class CountTrades(AggregateFunction):
    """Incremental count: (all, extended-hours) per symbol per open window (§4.5)."""

    def create_accumulator(self) -> tuple[int, int]:
        return 0, 0

    def add(self, value: tuple[str, int, bool], accumulator: tuple[int, int]) -> tuple[int, int]:
        return accumulator[0] + 1, accumulator[1] + int(value[2])

    def get_result(self, accumulator: tuple[int, int]) -> tuple[int, int]:
        return accumulator

    def merge(self, acc_a: tuple[int, int], acc_b: tuple[int, int]) -> tuple[int, int]:
        return acc_a[0] + acc_b[0], acc_a[1] + acc_b[1]


class EmitWindow(ProcessWindowFunction):
    """Attach symbol and window bounds to the single result from CountTrades."""

    def process(
        self,
        key: str,
        context: ProcessWindowFunction.Context[TimeWindow],
        elements: Iterable[tuple[int, int]],
    ) -> Iterator[str]:
        window = context.window()
        for count, extended in elements:
            yield window_record(key, window.start, window.end, count, extended)


# --- Wiring ------------------------------------------------------------------


def kafka_properties() -> dict[str, str]:
    jaas = (
        f"{PLAIN_LOGIN_MODULE} required "
        f'username="{os.environ["CONFLUENT_API_KEY"]}" '
        f'password="{os.environ["CONFLUENT_API_SECRET"]}";'
    )
    return {
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.jaas.config": jaas,
    }


def source_partition_count() -> int:
    admin = AdminClient(
        {
            "bootstrap.servers": os.environ["CONFLUENT_BOOTSTRAP_SERVERS"],
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": os.environ["CONFLUENT_API_KEY"],
            "sasl.password": os.environ["CONFLUENT_API_SECRET"],
        }
    )
    topic = admin.list_topics(SOURCE_TOPIC, timeout=15).topics[SOURCE_TOPIC]
    if topic.error is not None:
        raise RuntimeError(f"cannot read {SOURCE_TOPIC} metadata: {topic.error}")
    return len(topic.partitions)


def to_epoch_ms(iso: str) -> int:
    return int(datetime.fromisoformat(iso).timestamp() * 1000)


def build_source(start: str, until: str | None) -> KafkaSource:
    builder = (
        KafkaSource.builder()
        .set_bootstrap_servers(os.environ["CONFLUENT_BOOTSTRAP_SERVERS"])
        .set_topics(SOURCE_TOPIC)
        .set_group_id(GROUP_ID)
        .set_value_only_deserializer(SimpleStringSchema())
    )
    if start == "latest":
        builder.set_starting_offsets(KafkaOffsetsInitializer.latest())
    else:
        builder.set_starting_offsets(KafkaOffsetsInitializer.timestamp(to_epoch_ms(start)))
    if until is not None:
        # Bounded replay: at the end Flink advances the watermark to +inf, so
        # every remaining window fires.
        builder.set_bounded(KafkaOffsetsInitializer.timestamp(to_epoch_ms(until)))
    for key, value in kafka_properties().items():
        builder.set_property(key, value)
    return builder.build()


def build_sink(topic: str) -> KafkaSink:
    # No record key: PyFlink's key serializer sees the whole record, not one
    # field. The topic has one partition, and (symbol, window_start) in the
    # value identifies a window (§4.8).
    builder = (
        KafkaSink.builder()
        .set_bootstrap_servers(os.environ["CONFLUENT_BOOTSTRAP_SERVERS"])
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
    )
    for key, value in kafka_properties().items():
        builder.set_property(key, value)
    return builder.build()


def build_env(parallelism: int, restore: str | None) -> StreamExecutionEnvironment:
    config = Configuration()
    config.set_string("execution.checkpointing.dir", CHECKPOINT_DIR.as_uri())
    # Keep the last checkpoint when the job is cancelled or killed, so it can be
    # restored with --restore (default deletes it on cancellation).
    config.set_string(
        "execution.checkpointing.externalized-checkpoint-retention", "RETAIN_ON_CANCELLATION"
    )
    if restore is not None:
        # Window state and Kafka offsets both come from the checkpoint; --from is
        # ignored for partitions the checkpoint covers (§4.7).
        config.set_string("execution.state-recovery.path", Path(restore).resolve().as_uri())
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(parallelism)
    env.enable_checkpointing(CHECKPOINT_INTERVAL_MS)
    env.add_jars(CONNECTOR_JAR.as_uri())
    return env


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--from", dest="start", default="latest", help="'latest' or ISO time")
    parser.add_argument("--until", default=None, help="ISO time; makes the run bounded")
    parser.add_argument("--sink", choices=["print", "kafka"], default="print")
    parser.add_argument("--parallelism", type=int, default=PARALLELISM)
    parser.add_argument("--restore", default=None, help="checkpoint dir (chk-N) to resume from")
    args = parser.parse_args()

    load_dotenv(FLINK_DIR.parent / ".env")
    try:
        check_parallelism(args.parallelism, source_partition_count())
    except ValueError as e:
        parser.error(str(e))
    env = build_env(args.parallelism, args.restore)

    raw = env.from_source(
        build_source(args.start, args.until),
        WatermarkStrategy.no_watermarks(),  # watermarks come after parsing
        "trades.raw",
    )
    trades = raw.process(ParseTrade(), output_type=TRADE_TYPE).name("parse")

    watermarks = (
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(OUT_OF_ORDERNESS_SEC))
        .with_idleness(Duration.of_seconds(IDLENESS_SEC))
        .with_timestamp_assigner(TradeTime())
    )
    counts = (
        trades.assign_timestamps_and_watermarks(watermarks)
        .key_by(lambda t: t[0], key_type=Types.STRING())
        .window(TumblingEventTimeWindows.of(Time.minutes(1)))
        .side_output_late_data(LATE)
        .aggregate(
            CountTrades(),
            window_function=EmitWindow(),
            accumulator_type=ACC_TYPE,
            output_type=Types.STRING(),
        )
        .name("count-1m")
    )

    # One record per late or malformed trade (§4.10).
    late = counts.get_side_output(LATE).map(
        lambda t: dq_record("late", t[1], symbol=t[0]), output_type=Types.STRING()
    )
    data_quality = trades.get_side_output(MALFORMED).union(late)

    if args.sink == "kafka":
        counts.sink_to(build_sink(SINK_TOPIC)).name(SINK_TOPIC)
        data_quality.sink_to(build_sink(DQ_TOPIC)).name(DQ_TOPIC)
    else:
        counts.map(lambda r: "COUNT " + r, output_type=Types.STRING()).print()
        data_quality.map(lambda r: "DQ " + r, output_type=Types.STRING()).print()

    env.execute("trade-count-1m")


if __name__ == "__main__":
    main()
