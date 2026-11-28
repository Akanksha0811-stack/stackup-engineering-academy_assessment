"""
Presight - Task 3.2: Kafka streaming pipeline
Author: Akanksha Shreya

Follows tasks/03_big_data/INSTRUCTIONS.md section 3.2 exactly:

  3.2a  topics:  presight.project.events (3 partitions), presight.escalations.critical (1)
  3.2b  producer: reads ONLY datasets/events_stream/events_2025_01.jsonl (8,333 events),
                  adds `produced_at` to each message, key = event_type,
                  sleeps 50 ms between messages, logs every 100th message, tracks total sent
  3.2c  consumer: subscribes to presight.project.events, logs every 100th message,
                  accumulates a count per event_type
  3.2d  forwarding (inside the consumer): event_type == 'escalation_raised' AND
                  payload.severity == 'Critical'  ->  presight.escalations.critical,
                  forwarded count logged
  3.2e  summary: outputs/kafka/summary.json - run timestamp, total consumed, count per
                  event_type, critical escalations forwarded, throughput (msgs/s)

Earlier versions streamed all 12 monthly files and forwarded critical events from the
PRODUCER; both deviated from the brief and are fixed here.

Run (Kafka up via `docker compose up -d`):
    python kafka_streaming.py topics                  # create/verify the topics
    python kafka_streaming.py consume                 # terminal A (stops when all 8,333 arrive)
    python kafka_streaming.py produce                 # terminal B (~7 min at 50 ms/message)
    python kafka_streaming.py run                     # reset topics, then consume + produce concurrently

Environment: KAFKA_BOOTSTRAP (default localhost:9092), EVENTS_FILE, KAFKA_OUTPUT_DIR.
Throughput is measured on the consumer from first to last message and is bounded by the
producer's 50 ms sleep (about 20 messages/second) - it is not a broker limit.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import threading
import time
import uuid
from collections import Counter
from datetime import datetime, timezone

from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("kafka_streaming")


def _repo_root() -> str:
    d = os.path.dirname(os.path.abspath(__file__))
    for _ in range(7):
        if os.path.isdir(os.path.join(d, "datasets")):
            return d
        d = os.path.dirname(d)
    return os.getcwd()


BASE_DIR = _repo_root()
# The brief reads January only: 8,333 events. (All 12 files are Spark's job, not Kafka's.)
EVENTS_FILE = os.environ.get("EVENTS_FILE", os.path.join(BASE_DIR, "datasets", "events_stream", "events_2025_01.jsonl"))
OUTPUT_DIR = os.environ.get("KAFKA_OUTPUT_DIR", os.path.join(BASE_DIR, "outputs", "kafka"))

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_EVENTS = "presight.project.events"
TOPIC_CRITICAL = "presight.escalations.critical"
TOPICS = {TOPIC_EVENTS: 3, TOPIC_CRITICAL: 1}
LOG_EVERY = 100


# ------------------------------------------------------------------ 3.2a setup
def create_topics() -> dict:
    """Create both topics (idempotent) and verify partition counts against the brief."""
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP)
    try:
        for name, partitions in TOPICS.items():
            try:
                admin.create_topics([NewTopic(name=name, num_partitions=partitions, replication_factor=1)])
                logger.info("Created topic %s (%d partitions)", name, partitions)
            except TopicAlreadyExistsError:
                logger.info("Topic %s already exists", name)
        time.sleep(1)
    finally:
        admin.close()

    consumer = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP)
    try:
        actual = {name: len(consumer.partitions_for_topic(name) or []) for name in TOPICS}
    finally:
        consumer.close()
    for name, expected in TOPICS.items():
        status = "OK" if actual[name] == expected else "MISMATCH"
        logger.info("Topic %s: %d partitions (expected %d) %s", name, actual[name], expected, status)
        if actual[name] != expected:
            raise RuntimeError(f"topic {name} has {actual[name]} partitions, expected {expected}")
    return actual


def reset_topics() -> None:
    """Delete and recreate both topics so a run starts from empty topics (exact, repeatable counts)."""
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP)
    try:
        existing = [t for t in TOPICS if t in set(admin.list_topics())]
        if existing:
            admin.delete_topics(existing)
            deadline = time.time() + 60
            while time.time() < deadline and any(t in set(admin.list_topics()) for t in existing):
                time.sleep(1)
            logger.info("Deleted topics %s", existing)
    finally:
        admin.close()
    create_topics()


# ------------------------------------------------------------------ 3.2b producer
def run_producer(events_file: str = None, sleep_ms: float = 50, limit: int = None) -> int:
    events_file = events_file or EVENTS_FILE
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
        retries=3,
    )
    sent = 0
    logger.info("Producing %s to %s (sleep %.0f ms between messages)", os.path.basename(events_file), TOPIC_EVENTS, sleep_ms)
    with open(events_file, "r", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            event = json.loads(line)
            event["produced_at"] = datetime.now(timezone.utc).isoformat()
            producer.send(TOPIC_EVENTS, key=event["event_type"], value=event)
            sent += 1
            if sent % LOG_EVERY == 0:
                logger.info("PRODUCED %d messages (last: %s %s)", sent, event["event_id"], event["event_type"])
            if limit and sent >= limit:
                break
            time.sleep(sleep_ms / 1000.0)
    producer.flush()
    producer.close()
    logger.info("Producer finished. Total sent: %d", sent)
    return sent


# ------------------------------------------------------------------ 3.2c / 3.2d / 3.2e consumer
def _critical_topic_end_offset() -> int:
    c = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP)
    try:
        tp = TopicPartition(TOPIC_CRITICAL, 0)
        c.assign([tp])
        return c.end_offsets([tp])[tp]
    finally:
        c.close()


def run_consumer(group_id: str = None, expected: int = None, idle_timeout_s: int = 60, output_path: str = None) -> dict:
    """
    Consume presight.project.events, count per event_type, forward Critical escalations,
    then write outputs/kafka/summary.json.

    Stops when `expected` messages have arrived (default: the number of events in the
    January file) or when no message arrives for `idle_timeout_s` seconds.
    """
    if expected is None:
        with open(EVENTS_FILE, encoding="utf-8") as f:
            expected = sum(1 for line in f if line.strip())
    output_path = output_path or os.path.join(OUTPUT_DIR, "summary.json")
    group_id = group_id or "presight-consumer-%s" % uuid.uuid4().hex[:8]

    critical_before = _critical_topic_end_offset()
    consumer = KafkaConsumer(
        TOPIC_EVENTS,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=group_id,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        consumer_timeout_ms=idle_timeout_s * 1000,
    )
    forwarder = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
    )

    counts, consumed, forwarded = Counter(), 0, 0
    first_at = last_at = None
    logger.info("Consumer %s subscribed to %s; expecting %d messages", group_id, TOPIC_EVENTS, expected)
    for message in consumer:
        now = time.time()
        first_at = first_at or now
        last_at = now
        event = message.value
        consumed += 1
        counts[event.get("event_type", "unknown")] += 1
        if consumed % LOG_EVERY == 0:
            logger.info("CONSUMED %d messages (partition %d offset %d)", consumed, message.partition, message.offset)

        payload = event.get("payload") or {}
        if event.get("event_type") == "escalation_raised" and payload.get("severity") == "Critical":
            forwarder.send(TOPIC_CRITICAL, key=event["event_type"], value=event)
            forwarded += 1
            logger.info("FORWARDED critical escalation #%d: %s (project %s)", forwarded, event["event_id"], event.get("project_id"))
        if consumed >= expected:
            break

    forwarder.flush()
    forwarder.close()
    consumer.close()

    # Proof from the broker itself that the forwards landed on the critical topic.
    on_broker = _critical_topic_end_offset() - critical_before
    elapsed = (last_at - first_at) if consumed > 1 else 0.0
    summary = {
        "run_timestamp": datetime.now(timezone.utc).isoformat(),
        "source_file": os.path.basename(EVENTS_FILE),
        "total_messages_consumed": consumed,
        "expected_messages": expected,
        "count_per_event_type": dict(counts.most_common()),
        "critical_escalations_forwarded": forwarded,
        "critical_messages_confirmed_on_broker": on_broker,
        "throughput_msgs_per_sec": round(consumed / elapsed, 1) if elapsed else 0.0,
        "consume_seconds": round(elapsed, 1),
        "note": "throughput is bounded by the producer's sleep between messages (brief: 50 ms => about 20 msg/s), not by the broker",
    }
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)
    logger.info("Consumer finished: %d consumed, %d critical forwarded (%d confirmed on broker), %.1f msg/s",
                consumed, forwarded, on_broker, summary["throughput_msgs_per_sec"])
    logger.info("Summary written to %s", output_path)
    if consumed != expected:
        raise RuntimeError(f"consumed {consumed} messages but expected {expected}")
    if on_broker != forwarded:
        raise RuntimeError(f"forwarded {forwarded} critical events but the broker holds {on_broker}")
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("mode", choices=["topics", "reset", "produce", "consume", "run"])
    parser.add_argument("--sleep-ms", type=float, default=50, help="producer sleep between messages (brief: 50)")
    parser.add_argument("--limit", type=int, default=None, help="produce only the first N events (testing)")
    args = parser.parse_args()

    if args.mode == "topics":
        create_topics()
    elif args.mode == "reset":
        reset_topics()
    elif args.mode == "produce":
        create_topics()
        run_producer(sleep_ms=args.sleep_ms, limit=args.limit)
    elif args.mode == "consume":
        run_consumer(expected=args.limit)
    elif args.mode == "run":
        reset_topics()  # start from empty topics so the counts in summary.json are exact
        result = {}
        consumer_thread = threading.Thread(target=lambda: result.update(run_consumer(expected=args.limit)), daemon=True)
        consumer_thread.start()
        time.sleep(3)  # let the consumer join the group before the first message is produced
        run_producer(sleep_ms=args.sleep_ms, limit=args.limit)
        consumer_thread.join()


if __name__ == "__main__":
    main()
