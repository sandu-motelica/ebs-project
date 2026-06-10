import argparse
import asyncio
import json
import random
import time
from dataclasses import dataclass

from common.parser import parse_subscription
from common.protocol import (
    NOTIFICATION,
    build_register_subscriber,
    build_subscription_message,
    close_writer,
    read_message,
    send_message,
)


@dataclass(frozen=True)
class BrokerEndpoint:
    broker_id: str
    host: str
    port: int


class Subscriber:
    def __init__(
        self,
        subscriber_id,
        host,
        port,
        brokers,
        subscription_file,
        subscription_count=None,
        subscription_offset=0,
        random_seed=None,
    ):
        self.subscriber_id = subscriber_id
        self.host = host
        self.port = port
        self.brokers = list(brokers)
        self.subscription_file = subscription_file
        self.subscription_count = subscription_count
        self.subscription_offset = subscription_offset
        self.connected_broker = None
        self.subscriptions = []
        self.received_notifications = []
        self.received_notification_count = 0
        self.total_notification_latency = 0.0
        self.distinct_publication_ids = set()

        self._random = random.Random(random_seed)
        self.server = None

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
            subscriber_id=config["subscriber_id"],
            host=config["host"],
            port=config["port"],
            brokers=brokers,
            subscription_file=config["subscription_file"],
            subscription_count=config.get("subscription_count"),
            subscription_offset=config.get("subscription_offset", 0),
            random_seed=config.get("random_seed"),
        )

    async def start(self):
        self.server = await asyncio.start_server(
            self.handle_client,
            self.host,
            self.port,
            backlog=512,
        )
        print(f"[{self.subscriber_id}] listening on {self.host}:{self.port}")

    async def serve_forever(self):
        if self.server is None:
            await self.start()

        async with self.server:
            await self.server.serve_forever()

    async def stop(self):
        if self.server is None:
            return

        self.server.close()
        await self.server.wait_closed()
        self.server = None

    def choose_broker(self):
        if not self.brokers:
            raise ValueError("Subscriber needs at least one broker endpoint")

        self.connected_broker = self._random.choice(self.brokers)
        print(
            f"[{self.subscriber_id}] connected to broker "
            f"{self.connected_broker.broker_id} at "
            f"{self.connected_broker.host}:{self.connected_broker.port}"
        )
        return self.connected_broker

    def load_subscriptions(self):
        self.subscriptions = []

        with open(self.subscription_file, "r", encoding="utf-8") as input_file:
            lines = input_file.read().splitlines()

        selected_lines = lines[self.subscription_offset :]
        if self.subscription_count is not None:
            selected_lines = selected_lines[: self.subscription_count]

        for index, line in enumerate(selected_lines, start=1):
            subscription_id = f"{self.subscriber_id}_{index}"
            self.subscriptions.append(
                {
                    "subscription_id": subscription_id,
                    "conditions": parse_subscription(line),
                }
            )

        print(
            f"[{self.subscriber_id}] loaded {len(self.subscriptions)} subscriptions "
            f"from {self.subscription_file}"
        )
        return self.subscriptions

    async def bootstrap(self):
        if self.server is None:
            await self.start()

        if not self.subscriptions:
            self.load_subscriptions()

        broker = self.connected_broker or self.choose_broker()
        await self.register_and_send_subscriptions(broker)

    async def register_and_send_subscriptions(self, broker):
        reader, writer = await asyncio.open_connection(broker.host, broker.port)
        try:
            await send_message(
                writer,
                build_register_subscriber(self.subscriber_id, self.host, self.port),
            )

            for subscription in self.subscriptions:
                await send_message(
                    writer,
                    build_subscription_message(
                        self.subscriber_id,
                        subscription["subscription_id"],
                        subscription["conditions"],
                    ),
                )
        finally:
            await close_writer(writer)

        print(
            f"[{self.subscriber_id}] sent register message and "
            f"{len(self.subscriptions)} subscriptions to {broker.broker_id}"
        )

    async def handle_client(self, reader, writer):
        peer_name = writer.get_extra_info("peername")

        try:
            while True:
                message = await read_message(reader)
                if message is None:
                    break
                await self.handle_message(message)
        except Exception as exc:
            print(f"[{self.subscriber_id}] error while handling {peer_name}: {exc}")
        finally:
            await close_writer(writer)

    async def handle_message(self, message):
        if message["type"] != NOTIFICATION:
            raise ValueError(
                f"Subscriber received unsupported message type: {message['type']!r}"
            )

        received_at = time.time()
        latency = received_at - message["created_at"]
        notification_record = {
            "publication_id": message["publication_id"],
            "subscription_id": message["subscription_id"],
            "created_at": message["created_at"],
            "received_at": received_at,
            "latency": latency,
            "publication": message["publication"],
        }
        self.received_notifications.append(notification_record)
        self.received_notification_count += 1
        self.total_notification_latency += latency
        self.distinct_publication_ids.add(message["publication_id"])

        print(
            f"[{self.subscriber_id}] received {message['publication_id']} "
            f"for {message['subscription_id']} with latency "
            f"{latency * 1000:.2f} ms"
        )

    def get_average_latency(self):
        if not self.received_notifications:
            return 0.0

        return sum(
            notification["latency"] for notification in self.received_notifications
        ) / len(self.received_notifications)

    def export_stats(self):
        return {
            "subscriber_id": self.subscriber_id,
            "subscription_count": len(self.subscriptions),
            "connected_broker": (
                self.connected_broker.broker_id if self.connected_broker else None
            ),
            "received_notifications_total": self.received_notification_count,
            "total_latency_seconds": self.total_notification_latency,
            "distinct_publications": sorted(self.distinct_publication_ids),
        }


def load_config(config_path):
    with open(config_path, "r", encoding="utf-8") as config_file:
        return json.load(config_file)


async def run_subscriber(config_path):
    subscriber = Subscriber.from_config(load_config(config_path))
    await subscriber.bootstrap()
    await subscriber.serve_forever()


def main():
    parser = argparse.ArgumentParser(description="Run a subscriber node.")
    parser.add_argument(
        "--config",
        required=True,
        help="Path to the subscriber JSON configuration file.",
    )
    args = parser.parse_args()

    asyncio.run(run_subscriber(args.config))


if __name__ == "__main__":
    main()
