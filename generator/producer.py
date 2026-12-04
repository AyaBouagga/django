"""Send simulated bookstore events to Kafka.

Example (inside the app container):
    python -m generator.producer --sessions 200
"""

from __future__ import annotations

import argparse
import json
import logging
import os

from generator.events import generate

log = logging.getLogger("producer")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Produce bookstore events to Kafka")
    parser.add_argument("--sessions", type=int, default=200, help="Number of sessions")
    parser.add_argument("--seed", type=int, default=None, help="Random seed (reproducible runs)")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    from confluent_kafka import Producer  # imported here so tests do not need the client

    servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = os.environ.get("KAFKA_TOPIC", "bookstore.events")
    producer = Producer({"bootstrap.servers": servers, "enable.idempotence": True})

    events = generate(args.sessions, seed=args.seed)
    for event in events:
        # Keying by session keeps a session's events in order within one partition.
        producer.produce(topic, key=event["session_id"], value=json.dumps(event))
        producer.poll(0)
    producer.flush()
    log.info("Sent %d events (%d sessions) to %s", len(events), args.sessions, topic)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
