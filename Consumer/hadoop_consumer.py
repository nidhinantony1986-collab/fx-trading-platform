"""Single-writer raw quote archive: Kafka -> batches of JSON Lines in HDFS."""
import argparse
import base64
from collections import defaultdict
import json
import logging
import re
import time
from urllib.parse import quote
from uuid import uuid4
from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from HDFS_CLIENT import HDFS, load_config

LOG = logging.getLogger(__name__)
BATCH_FILE = re.compile(r"batch-(\d+)-(\d+)\.jsonl")


def reject_constant(value):
    raise ValueError(f"Invalid JSON number: {value}")


def envelope(message):
    if message.value() is None:
        raise ValueError("Null Kafka values are not quote events")
    raw = message.value().decode("utf-8")
    if not isinstance(json.loads(raw, parse_constant=reject_constant), dict):
        raise ValueError("Expected a JSON quote object")
    metadata = {"topic": message.topic(), "partition": message.partition(),
                "offset": message.offset(), "kafka_timestamp_ms": message.timestamp()[1],
                "key_base64": base64.b64encode(message.key()).decode() if message.key() is not None else None}
    # Embed the original JSON text: no price conversion or rounding.
    return json.dumps(metadata)[:-1] + ',"quote":' + raw.strip().replace("\n", " ").replace("\r", " ") + "}\n"


class Archive:
    def __init__(self, client, root):
        self.client, self.root = client, root.rstrip("/")
        self.last_saved = {}

    def write(self, messages):
        # Validate every record before starting this batch's writes.
        prepared = []
        for message in messages:
            try:
                prepared.append((message, envelope(message)))
            except (ValueError, UnicodeDecodeError) as exc:
                raise ValueError(f"Invalid quote: {message.topic()} partition={message.partition()} "
                                 f"offset={message.offset()}: {exc}") from exc
        groups = defaultdict(list)
        for message, line in prepared:
            groups[(message.topic(), message.partition())].append((message, line))
        stored = 0
        for key, rows in groups.items():
            topic, partition = key
            folder = f"{self.root}/topic={quote(topic, safe='')}/partition={partition}"
            if key not in self.last_saved:
                self.client.mkdir(folder)
                ends = [int(match.group(2)) for entry in self.client.list(folder)
                        if entry["type"] == "FILE" and (match := BATCH_FILE.fullmatch(entry["pathSuffix"]))]
                self.last_saved[key] = max(ends, default=-1)
            fresh = [(m, line) for m, line in rows if m.offset() > self.last_saved[key]]
            if not fresh:
                continue
            start, end = fresh[0][0].offset(), fresh[-1][0].offset()
            destination = f"{folder}/batch-{start:020d}-{end:020d}.jsonl"
            temporary = f"{folder}/.pending-{uuid4().hex}"
            self.client.write(temporary, "".join(line for _, line in fresh).encode("utf-8"))
            self.client.rename(temporary, destination)
            self.last_saved[key] = end
            stored += len(fresh)
        return stored


def persist_and_commit(consumer, archive, messages):
    stored = archive.write(messages)
    offsets = {}
    for message in messages:
        key = message.topic(), message.partition()
        offsets[key] = max(offsets.get(key, 0), message.offset() + 1)
    result = consumer.commit(offsets=[TopicPartition(t, p, o) for (t, p), o in offsets.items()],
                             asynchronous=False)
    for partition in result or []:
        if partition.error is not None:
            raise KafkaException(partition.error)
    LOG.info("read=%s stored=%s already_saved=%s", len(messages), stored, len(messages) - stored)


def run(config, group=None, idle_timeout=0):
    if config["batch_size"] < 1 or config["flush_seconds"] <= 0:
        raise ValueError("batch_size and flush_seconds must be positive")
    client = HDFS(config)
    consumer = None
    pending = []
    active = True
    started = last_message = time.monotonic()
    archive = Archive(client, config["hdfs_root"])

    def flush():
        nonlocal started
        if pending:
            persist_and_commit(consumer, archive, pending)
            pending.clear()
        started = time.monotonic()

    def revoke(_consumer, _partitions):
        if active:
            flush()

    def lost(_consumer, _partitions):
        pending.clear()  # The new owner must replay anything not committed.

    try:
        consumer = Consumer({"bootstrap.servers": config["bootstrap_servers"],
            "broker.address.family": "v4", "group.id": group or config["group_id"],
            "auto.offset.reset": "earliest", "enable.auto.commit": False,
            "enable.auto.offset.store": False, "allow.auto.create.topics": False})
        consumer.subscribe([config["topic"]], on_revoke=revoke, on_lost=lost)
        LOG.info("Listening on %s; group=%s", config["topic"], group or config["group_id"])
        try:
            while True:
                message = consumer.poll(0.25)
                if message is not None:
                    if message.error():
                        if message.error().code() != KafkaError._PARTITION_EOF:
                            raise KafkaException(message.error())
                    else:
                        pending.append(message)
                        last_message = time.monotonic()
                if len(pending) >= config["batch_size"] or time.monotonic() - started >= config["flush_seconds"]:
                    flush()
                if idle_timeout and time.monotonic() - last_message >= idle_timeout:
                    flush()
                    return
        except KeyboardInterrupt:
            flush()
    finally:
        active = False
        if consumer is not None:
            consumer.close()
        client.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--group", help="Use a new group to test replay")
    parser.add_argument("--idle-timeout", type=float, default=0)
    args = parser.parse_args()
    if args.idle_timeout < 0:
        parser.error("--idle-timeout must be nonnegative")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run(load_config(), args.group, args.idle_timeout)