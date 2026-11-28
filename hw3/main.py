import argparse
import json
import os
import signal
import sqlite3
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition

BOOTSTRAP = os.getenv("BOOTSTRAP_SERVERS", "localhost:19092,localhost:29092,localhost:39092")
RUN_ID = os.getenv("RUN_ID", "demo")
LIMIT = int(os.getenv("EVENTS_PER_USER", "0"))
USERS_PER_PRODUCER = 4
running = True


def stop(signum, frame):
    global running
    running = False


def now():
    return datetime.now(timezone.utc).isoformat()


def user_id(pod, user):
    return f"{RUN_ID}/{pod}/{user}"


def open_sink():
    db = sqlite3.connect("/data/sink.db", timeout=30)
    with db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS processed (
                id INTEGER PRIMARY KEY,
                event_id TEXT NOT NULL UNIQUE,
                user_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                pod INTEGER NOT NULL,
                topic TEXT NOT NULL,
                partition_id INTEGER NOT NULL,
                offset_id INTEGER NOT NULL
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS duplicates (
                user_id TEXT PRIMARY KEY,
                count INTEGER NOT NULL
            )
        """)
    return db


def make_producer():
    return Producer({
        "bootstrap.servers": BOOTSTRAP,
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": 15000,
        "sticky.partitioning.linger.ms": 0,
    })


def send(producer, topic, value, key=None, headers=None):
    errors = []

    def delivered(error, message):
        if error:
            errors.append(error)

    producer.produce(topic, value=value, key=key, headers=headers, on_delivery=delivered)
    producer.flush()
    if errors:
        raise KafkaException(errors[0])


def produce(pod):
    mode = os.getenv("KEY_MODE", "user_id")
    if mode not in ("user_id", "none"):
        raise ValueError("KEY_MODE must be user_id or none")
    interval = 1 / float(os.getenv("EVENTS_PER_SECOND", "10"))
    producer = make_producer()
    types = ("page_view", "add_to_cart", "purchase")
    seq = 1
    while running and (LIMIT == 0 or seq <= LIMIT):
        for user in range(1, USERS_PER_PRODUCER + 1):
            if not running:
                return
            started = time.monotonic()
            owner = user_id(pod, user)
            event = {
                "event_id": str(uuid.uuid4()),
                "user_id": owner,
                "type": types[(seq + user) % 3],
                "seq": seq,
                "produced_at": now(),
                "payload": {"poison": (seq + 10 * user) % 50 == 0},
            }
            value = json.dumps(event).encode()
            key = owner.encode() if mode == "user_id" else None
            while running:
                try:
                    send(producer, "events", value, key)
                    break
                except KafkaException as error:
                    print(f"producer={pod} user={owner} seq={seq} send failed: {error}")
                    time.sleep(1)
            if seq == 1 or seq % 10 == 0:
                print(f"producer={pod} user={owner} seq={seq} confirmed={running}")
            time.sleep(max(0, interval - (time.monotonic() - started)))
        seq += 1


def save(db, event, pod, message):
    with db:
        result = db.execute("""
            INSERT INTO processed (event_id, user_id, seq, pod, topic, partition_id, offset_id)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(event_id) DO NOTHING
        """, (event["event_id"], event["user_id"], event["seq"], pod,
              message.topic(), message.partition(), message.offset()))
        if result.rowcount == 0:
            db.execute("""
                INSERT INTO duplicates VALUES (?, 1)
                ON CONFLICT(user_id) DO UPDATE SET count = count + 1
            """, (event["user_id"],))
            print(f"pod={pod} duplicate partition={message.partition()} offset={message.offset()}")


def process(db, event, pod, message, delay):
    time.sleep(delay)
    if event["payload"].get("poison"):
        raise ValueError("poison event")
    save(db, event, pod, message)


def consume(pod):
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "events-processor",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
        "session.timeout.ms": 10000,
    })
    producer = make_producer()
    db = open_sink()
    pending = {}
    delay = int(os.getenv("PROCESSING_DELAY_MS", "25")) / 1000
    commit_interval = int(os.getenv("COMMIT_INTERVAL_MS", "1000")) / 1000

    def commit():
        if not pending:
            return
        try:
            result = consumer.commit(offsets=list(pending.values()), asynchronous=False)
            for partition in result:
                if partition.error:
                    print(f"pod={pod} commit failed: {partition}")
                else:
                    pending.pop(partition.partition, None)
        except KafkaException as error:
            print(f"pod={pod} commit failed: {error}")

    def assigned(client, partitions):
        try:
            print(f"pod={pod} assigned committed={client.committed(partitions, timeout=10)}")
        except KafkaException as error:
            print(f"pod={pod} assigned={partitions} committed lookup failed: {error}")

    def revoked(client, partitions):
        print(f"pod={pod} revoked={partitions}")
        commit()
        pending.clear()

    def lost(client, partitions):
        print(f"pod={pod} lost={partitions}")
        pending.clear()

    consumer.subscribe(["events"], on_assign=assigned, on_revoke=revoked, on_lost=lost)
    next_commit = time.monotonic() + commit_interval
    try:
        while running:
            message = consumer.poll(0.25)
            if message is not None:
                if message.error():
                    print(f"pod={pod} poll: {message.error()}")
                else:
                    event = json.loads(message.value())
                    reason = ""
                    for attempt in range(1, 4):
                        try:
                            process(db, event, pod, message, delay)
                            break
                        except ValueError as error:
                            reason = str(error)
                            print(f"pod={pod} {reason} attempt={attempt} "
                                  f"partition={message.partition()} offset={message.offset()}")
                    else:
                        headers = {
                            "error": reason,
                            "source_topic": message.topic(),
                            "source_partition": str(message.partition()),
                            "source_offset": str(message.offset()),
                        }
                        try:
                            send(producer, "events.dlt", message.value(), message.key(), headers)
                        except KafkaException as error:
                            print(f"pod={pod} DLT send failed: {error}")
                            consumer.seek(TopicPartition(message.topic(), message.partition(), message.offset()))
                            continue
                    pending[message.partition()] = TopicPartition(
                        message.topic(), message.partition(), message.offset() + 1
                    )
            if time.monotonic() >= next_commit:
                commit()
                next_commit = time.monotonic() + commit_interval
    finally:
        commit()
        consumer.close()
        db.close()


def read_topic(topic):
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": f"verify-{uuid.uuid4()}",
        "enable.auto.commit": False,
        "enable.partition.eof": True,
    })
    try:
        metadata = consumer.list_topics(topic, timeout=10).topics[topic]
        if metadata.error:
            raise KafkaException(metadata.error)
        starts = []
        ends = {}
        for partition in metadata.partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)
            if high > low:
                starts.append(TopicPartition(topic, partition, low))
                ends[partition] = high
        consumer.assign(starts)
        while ends:
            message = consumer.poll(10)
            if message is None:
                raise RuntimeError(f"Timeout reading {topic}")
            partition = message.partition()
            if message.error():
                if message.error().code() != KafkaError._PARTITION_EOF:
                    raise KafkaException(message.error())
                if partition in ends and message.offset() >= ends[partition]:
                    ends.pop(partition)
                continue
            if partition in ends:
                if message.offset() < ends[partition]:
                    yield json.loads(message.value())
                if message.offset() + 1 >= ends[partition]:
                    ends.pop(partition)
    finally:
        consumer.close()


def verify():
    print(f"{'kara-victor'} {now()}")
    prefix = RUN_ID + "/"
    source = defaultdict(set)
    dlt = defaultdict(set)
    poison = defaultdict(set)
    for event in read_topic("events"):
        owner = event["user_id"]
        if owner.startswith(prefix):
            source[owner].add(event["seq"])
            if event["payload"].get("poison"):
                poison[owner].add(event["seq"])
    for event in read_topic("events.dlt"):
        owner = event["user_id"]
        if owner.startswith(prefix):
            dlt[owner].add(event["seq"])

    sink = defaultdict(set)
    maximum = defaultdict(int)
    out_of_order = defaultdict(int)
    db = open_sink()
    try:
        with db:
            db.execute("BEGIN")
            rows = db.execute("SELECT user_id, seq FROM processed ORDER BY id")
            for owner, seq in rows:
                if owner.startswith(prefix):
                    sink[owner].add(seq)
                    if seq < maximum[owner]:
                        out_of_order[owner] += 1
                    maximum[owner] = max(maximum[owner], seq)
            duplicates = sum(count for owner, count in db.execute("SELECT user_id, count FROM duplicates")
                             if owner.startswith(prefix))
    finally:
        db.close()

    failed = not source
    print(f"run={RUN_ID}")
    for pod in range(1, 4):
        for user in range(1, USERS_PER_PRODUCER + 1):
            owner = user_id(pod, user)
            expected = set(range(1, (LIMIT or max(source[owner], default=0)) + 1))
            missing = (expected | source[owner]) - sink[owner] - dlt[owner]
            missing_dlt = poison[owner] - dlt[owner]
            wrong_route = (dlt[owner] - poison[owner]) | (sink[owner] & poison[owner])
            failed |= bool(missing or missing_dlt or wrong_route or not source[owner])
            print(f"{owner} sink={len(sink[owner])} dlt={len(dlt[owner])} "
                  f"missing={sorted(missing)} missing_dlt={sorted(missing_dlt)} "
                  f"wrong_route={sorted(wrong_route)} order_violations={out_of_order[owner]}")
    print(f"duplicates={duplicates} order_violations={sum(out_of_order.values())} "
          f"coverage={'FAIL' if failed else 'OK'}")
    return int(failed)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("role", choices=("producer", "consumer", "verify"))
    parser.add_argument("pod", type=int, nargs="?", choices=(1, 2, 3))
    args = parser.parse_args()
    if args.role == "verify":
        return verify()
    if args.pod is None:
        parser.error("pod number is required")
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    if args.role == "producer":
        produce(args.pod)
    else:
        consume(args.pod)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
