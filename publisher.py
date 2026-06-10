import argparse
import asyncio
import json
import random
import time
from dataclasses import dataclass

from common.parser import parse_publication
from common.protocol import build_publication_message, close_writer, send_message_protobuf


@dataclass(frozen=True)
class BrokerEndpoint:
    broker_id: str
    host: str
    port: int


class Publisher:
    def __init__(
        self,
        publisher_id,
        brokers,
        publication_file,
        publication_count=None,
        publication_offset=0,
        duration_seconds=180,
        publish_interval_seconds=0.0,
        repeat_publications=True,
        send_timeout_seconds=1.0,
        random_seed=None,
    ):
        self.publisher_id = publisher_id
        self.brokers = list(brokers)
        self.publication_file = publication_file
        self.publication_count = publication_count
        self.publication_offset = publication_offset
        self.duration_seconds = duration_seconds
        self.publish_interval_seconds = publish_interval_seconds
        self.repeat_publications = repeat_publications
        self.send_timeout_seconds = send_timeout_seconds
        self.connected_broker = None
        self.publications = []
        self.sent_count = 0

        self._random = random.Random(random_seed)

    @classmethod
    def from_config(cls, config):
        brokers = [
            BrokerEndpoint(
                broker_id=entry["broker_id"],
                host=entry["host"],
                port=entry["port"],
            )
            for entry in config["brokers"]
        ]
        return cls(
            publisher_id=config["publisher_id"],
            brokers=brokers,
            publication_file=config["publication_file"],
            publication_count=config.get("publication_count"),
            publication_offset=config.get("publication_offset", 0),
            duration_seconds=config.get("duration_seconds", 180),
            publish_interval_seconds=config.get("publish_interval_seconds", 0.0),
            repeat_publications=config.get("repeat_publications", True),
            send_timeout_seconds=config.get("send_timeout_seconds", 1.0),
            random_seed=config.get("random_seed"),
        )

    def choose_broker(self):
        if not self.brokers:
            raise ValueError("Publisher needs at least one broker endpoint")

        self.connected_broker = self._random.choice(self.brokers)
        print(
            f"[{self.publisher_id}] connected to broker "
            f"{self.connected_broker.broker_id} at "
            f"{self.connected_broker.host}:{self.connected_broker.port}"
        )
        return self.connected_broker

    def load_publications(self):
        self.publications = []

        with open(self.publication_file, "r", encoding="utf-8") as input_file:
            lines = input_file.read().splitlines()

        selected_lines = lines[self.publication_offset :]
        if self.publication_count is not None:
            selected_lines = selected_lines[: self.publication_count]

        for line in selected_lines:
            self.publications.append(parse_publication(line))

        print(
            f"[{self.publisher_id}] loaded {len(self.publications)} publications "
            f"from {self.publication_file}"
        )
        return self.publications

    async def publish_stream(self):
        if not self.publications:
            self.load_publications()
        if not self.publications:
            raise ValueError("Publisher has no publications to send")

        broker = self.connected_broker or self.choose_broker()
        loop = asyncio.get_running_loop()
        start_monotonic = loop.time()
        deadline = start_monotonic + self.duration_seconds
        start_time = time.time()
        publication_index = 0

        reader, writer = await asyncio.open_connection(broker.host, broker.port)
        try:
            while loop.time() < deadline:
                if not self.repeat_publications and publication_index >= len(self.publications):
                    print(
                        f"[{self.publisher_id}] exhausted publication pool after "
                        f"{self.sent_count} sends"
                    )
                    break

                publication = self.publications[publication_index % len(self.publications)]
                publication_index += 1
                self.sent_count += 1

                message = build_publication_message(
                    publication_id=f"{self.publisher_id}_{self.sent_count}",
                    created_at=time.time(),
                    publication=publication,
                    visited_brokers=[],
                    publisher_id=self.publisher_id,
                )
                try:
                    await asyncio.wait_for(
                        send_message_protobuf(writer, message),
                        timeout=self.send_timeout_seconds,
                    )
                except (ConnectionError, OSError) as exc:
                    print(
                        f"[{self.publisher_id}] connection to {broker.broker_id} "
                        f"was interrupted while sending {message['publication_id']}: {exc}"
                    )
                    break
                except asyncio.TimeoutError:
                    print(
                        f"[{self.publisher_id}] timed out while sending "
                        f"{message['publication_id']} to {broker.broker_id}"
                    )
                    break

                if self.publish_interval_seconds > 0:
                    remaining = deadline - loop.time()
                    if remaining <= 0:
                        break
                    await asyncio.sleep(min(self.publish_interval_seconds, remaining))
        finally:
            await close_writer(writer)

        elapsed = time.time() - start_time
        print(
            f"[{self.publisher_id}] sent {self.sent_count} publications "
            f"in {elapsed:.2f} seconds via {broker.broker_id}"
        )

    def export_stats(self):
        return {
            "publisher_id": self.publisher_id,
            "connected_broker": (
                self.connected_broker.broker_id if self.connected_broker else None
            ),
            "sent_count": self.sent_count,
            "duration_seconds": self.duration_seconds,
        }


def load_config(config_path):
    with open(config_path, "r", encoding="utf-8") as config_file:
        return json.load(config_file)


async def run_publisher(config_path):
    publisher = Publisher.from_config(load_config(config_path))
    await publisher.publish_stream()


def main():
    parser = argparse.ArgumentParser(description="Run a publisher node.")
    parser.add_argument(
        "--config",
        required=True,
        help="Path to the publisher JSON configuration file.",
    )
    args = parser.parse_args()

    asyncio.run(run_publisher(args.config))


if __name__ == "__main__":
    main()
