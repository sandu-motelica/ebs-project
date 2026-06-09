import argparse
import asyncio
import csv
import json
import sys
import time
from datetime import datetime
from datetime import timezone
from pathlib import Path

from broker import Broker
from common.encryption import FieldEncryptor
from publisher import Publisher
from subscriber import Subscriber


def split_counts(total, parts):
    base = total // parts
    remainder = total % parts
    return [base + (1 if index < remainder else 0) for index in range(parts)]


class SystemRunner:
    def __init__(self, config):
        self.config = config
        self.output_dir = Path(config.get("output_dir", "results"))
        self.output_dir.mkdir(parents=True, exist_ok=True)

        self.brokers = []
        self.subscribers = []
        self.publishers = []
        self.setup_started_at = None
        self.feed_started_at = None
        self.feed_ended_at = None
        self.experiment_ended_at = None

    def build_brokers(self):
        self.brokers = [Broker.from_config(entry) for entry in self.config["brokers"]]
        return self.brokers

    def build_subscribers(self):
        subscriber_entries = []
        broker_endpoints = self.config["brokers"]

        for entry in self.config["subscribers"]:
            subscriber_config = dict(entry)
            subscriber_config["brokers"] = [
                {
                    "broker_id": broker["broker_id"],
                    "host": broker["host"],
                    "port": broker["port"],
                }
                for broker in broker_endpoints
            ]
            subscriber_entries.append(Subscriber.from_config(subscriber_config))

        self.subscribers = subscriber_entries
        return self.subscribers

    def build_publishers(self):
        publisher_entries = []
        broker_endpoints = self.config["brokers"]

        for entry in self.config["publishers"]:
            publisher_config = dict(entry)
            publisher_config["brokers"] = [
                {
                    "broker_id": broker["broker_id"],
                    "host": broker["host"],
                    "port": broker["port"],
                }
                for broker in broker_endpoints
            ]
            publisher_entries.append(Publisher.from_config(publisher_config))

        self.publishers = publisher_entries
        return self.publishers

    async def start_brokers(self):
        for broker in self.brokers:
            await broker.start()

    async def start_subscribers(self):
        for subscriber in self.subscribers:
            await subscriber.bootstrap()

    def get_expected_subscription_total(self):
        return sum(len(subscriber.subscriptions) for subscriber in self.subscribers)

    def get_stored_subscription_total(self):
        return sum(len(broker.local_subscriptions) for broker in self.brokers)

    async def wait_for_subscription_distribution(self):
        expected_total = self.get_expected_subscription_total()
        timeout_seconds = self.config.get("subscription_distribution_timeout_seconds", 60)
        poll_interval_seconds = self.config.get("subscription_distribution_poll_seconds", 0.25)

        start_time = asyncio.get_running_loop().time()
        while True:
            stored_total = self.get_stored_subscription_total()
            if stored_total >= expected_total:
                print(
                    f"All subscriptions distributed: {stored_total}/{expected_total}"
                )
                return

            elapsed = asyncio.get_running_loop().time() - start_time
            if elapsed >= timeout_seconds:
                raise TimeoutError(
                    "Timed out while waiting for subscription distribution "
                    f"({stored_total}/{expected_total} stored)"
                )

            await asyncio.sleep(poll_interval_seconds)

    def schedule_broker_failures(self):
        failures = self.config.get("broker_failures", [])
        tasks = []
        for failure in failures:
            broker_id = failure["broker_id"]
            delay = failure["fail_after_seconds"]
            task = asyncio.create_task(self.fail_broker_after(broker_id, delay))
            tasks.append(task)
        return tasks

    async def fail_broker_after(self, broker_id, delay):
        await asyncio.sleep(delay)
        broker = next(
            (b for b in self.brokers if b.broker_id == broker_id), None
        )
        if broker is None:
            return
        print(f"\n{'=' * 60}")
        print(f"  SIMULATING FAILURE: stopping {broker_id}")
        print(f"{'=' * 60}\n")
        await broker.stop()

    async def run_publishers(self):
        publisher_tasks = [
            asyncio.create_task(publisher.publish_stream()) for publisher in self.publishers
        ]
        if not publisher_tasks:
            return

        max_duration = max(
            publisher.duration_seconds for publisher in self.publishers
        )
        shutdown_grace_seconds = self.config.get("publisher_shutdown_grace_seconds", 3)

        try:
            await asyncio.wait_for(
                asyncio.gather(*publisher_tasks),
                timeout=max_duration + shutdown_grace_seconds,
            )
        except asyncio.TimeoutError:
            print(
                "Publisher phase exceeded its allowed wall-clock window; "
                "cancelling remaining publisher tasks."
            )
            for task in publisher_tasks:
                task.cancel()
            await asyncio.gather(*publisher_tasks, return_exceptions=True)

    async def stop_all(self):
        for subscriber in self.subscribers:
            try:
                await asyncio.wait_for(subscriber.stop(), timeout=1)
            except asyncio.TimeoutError:
                print(f"Timed out while stopping subscriber {subscriber.subscriber_id}")
        for broker in self.brokers:
            try:
                await asyncio.wait_for(broker.stop(), timeout=1)
            except asyncio.TimeoutError:
                print(f"Timed out while stopping broker {broker.broker_id}")

    def collect_statistics(self):
        delivered_notifications = [
            notification
            for subscriber in self.subscribers
            for notification in subscriber.received_notifications
        ]

        feed_window_notifications = delivered_notifications
        if self.feed_started_at is not None and self.feed_ended_at is not None:
            feed_window_notifications = [
                notification
                for notification in delivered_notifications
                if self.feed_started_at <= notification["created_at"] <= self.feed_ended_at
            ]

        post_feed_notifications = [
            notification
            for notification in delivered_notifications
            if notification["created_at"] < (self.feed_started_at or float("-inf"))
            or notification["created_at"] > (self.feed_ended_at or float("inf"))
        ]

        all_latencies = [
            notification["latency"] for notification in feed_window_notifications
        ]
        distinct_publications = {
            notification["publication_id"] for notification in feed_window_notifications
        }

        stats = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "subscription_file": self.config["subscription_file"],
            "publication_file": self.config["publication_file"],
            "setup_started_at": self.setup_started_at,
            "feed_started_at": self.feed_started_at,
            "feed_ended_at": self.feed_ended_at,
            "experiment_ended_at": self.experiment_ended_at,
            "feed_window_seconds": (
                self.feed_ended_at - self.feed_started_at
                if self.feed_started_at is not None and self.feed_ended_at is not None
                else None
            ),
            "distribution_wait_seconds": self.config.get("distribution_wait_seconds", 2),
            "subscriptions_registered_total": sum(
                len(subscriber.subscriptions) for subscriber in self.subscribers
            ),
            "subscriber_subscription_counts": {
                subscriber.subscriber_id: len(subscriber.subscriptions)
                for subscriber in self.subscribers
            },
            "subscriber_connected_brokers": {
                subscriber.subscriber_id: subscriber.connected_broker.broker_id
                if subscriber.connected_broker
                else None
                for subscriber in self.subscribers
            },
            "received_notifications_total": len(feed_window_notifications),
            "received_notifications_outside_feed_window": len(post_feed_notifications),
            "distinct_publications_delivered": len(distinct_publications),
            "average_latency_ms": (
                (sum(all_latencies) / len(all_latencies)) * 1000 if all_latencies else 0.0
            ),
            "publishers": {
                publisher.publisher_id: {
                    "connected_broker": publisher.connected_broker.broker_id
                    if publisher.connected_broker
                    else None,
                    "sent_count": publisher.sent_count,
                    "duration_seconds": publisher.duration_seconds,
                }
                for publisher in self.publishers
            },
            "brokers": {
                broker.broker_id: {
                    "local_subscription_count": len(broker.local_subscriptions),
                    "known_subscribers_count": len(broker.known_subscribers),
                    "processed_publication_count": len(broker.processed_publications),
                    "subscription_routing_events": broker.subscription_routing_log,
                    "publication_routing_events": broker.publication_routing_log,
                }
                for broker in self.brokers
            },
        }
        return stats

    def write_statistics(self, stats):
        json_path = self.output_dir / self.config.get(
            "results_json", "system_results.json"
        )
        csv_path = self.output_dir / self.config.get(
            "results_csv", "system_results.csv"
        )

        with open(json_path, "w", encoding="utf-8") as json_file:
            json.dump(stats, json_file, indent=2)

        flat_row = {
            "generated_at": stats["generated_at"],
            "subscription_file": stats["subscription_file"],
            "publication_file": stats["publication_file"],
            "subscriptions_registered_total": stats["subscriptions_registered_total"],
            "received_notifications_total": stats["received_notifications_total"],
            "distinct_publications_delivered": stats["distinct_publications_delivered"],
            "average_latency_ms": round(stats["average_latency_ms"], 4),
            "total_publications_sent": sum(
                publisher["sent_count"] for publisher in stats["publishers"].values()
            ),
        }

        for subscriber_id, count in stats["subscriber_subscription_counts"].items():
            flat_row[f"{subscriber_id}_subscriptions"] = count

        for broker_id, broker_stats in stats["brokers"].items():
            flat_row[f"{broker_id}_local_subscriptions"] = broker_stats[
                "local_subscription_count"
            ]
            flat_row[f"{broker_id}_processed_publications"] = broker_stats[
                "processed_publication_count"
            ]

        with open(csv_path, "w", encoding="utf-8", newline="") as csv_file:
            writer = csv.DictWriter(csv_file, fieldnames=list(flat_row.keys()))
            writer.writeheader()
            writer.writerow(flat_row)

        return json_path, csv_path

    async def run(self):
        self.build_brokers()
        self.build_subscribers()
        self.build_publishers()

        encryption_config = self.config.get("encryption", {})
        if encryption_config.get("enabled"):
            encryptor = FieldEncryptor(encryption_config["key"])
            for publisher in self.publishers:
                publisher.encryptor = encryptor
            for subscriber in self.subscribers:
                subscriber.encryptor = encryptor
            print(f"Encryption enabled (OPE) — brokers will match on ciphertext")

        self.setup_started_at = time.time()

        try:
            print("Starting brokers...")
            await self.start_brokers()

            print("Starting subscribers and registering subscriptions...")
            await self.start_subscribers()

            print("Waiting for subscription distribution to finish...")
            await self.wait_for_subscription_distribution()

            distribution_wait_seconds = self.config.get("distribution_wait_seconds", 2)
            if distribution_wait_seconds > 0:
                print(
                    f"Waiting {distribution_wait_seconds} extra seconds for subscription distribution..."
                )
                await asyncio.sleep(distribution_wait_seconds)

            print("Starting publishers...")
            self.feed_started_at = time.time()
            failure_tasks = self.schedule_broker_failures()
            await self.run_publishers()
            self.feed_ended_at = time.time()
            for task in failure_tasks:
                task.cancel()

            post_publish_wait_seconds = self.config.get("post_publish_wait_seconds", 0)
            if post_publish_wait_seconds > 0:
                print(
                    f"Waiting {post_publish_wait_seconds} seconds for in-flight publications..."
                )
                await asyncio.sleep(post_publish_wait_seconds)
            self.experiment_ended_at = time.time()

            stats = self.collect_statistics()
            json_path, csv_path = self.write_statistics(stats)

            print(f"Results written to {json_path}")
            print(f"Results written to {csv_path}")
            return stats
        finally:
            print("Stopping system...")
            await self.stop_all()


def load_config(config_path):
    with open(config_path, "r", encoding="utf-8") as config_file:
        return json.load(config_file)


def build_default_config():
    subscription_counts = split_counts(10000, 3)
    subscription_offsets = [0, subscription_counts[0], subscription_counts[0] + subscription_counts[1]]

    brokers = [
        {
            "broker_id": "broker_1",
            "host": "127.0.0.1",
            "port": 6001,
            "neighbors": ["broker_2"],
            "all_brokers": [
                {"broker_id": "broker_1", "host": "127.0.0.1", "port": 6001},
                {"broker_id": "broker_2", "host": "127.0.0.1", "port": 6002},
                {"broker_id": "broker_3", "host": "127.0.0.1", "port": 6003},
            ],
        },
        {
            "broker_id": "broker_2",
            "host": "127.0.0.1",
            "port": 6002,
            "neighbors": ["broker_1", "broker_3"],
            "all_brokers": [
                {"broker_id": "broker_1", "host": "127.0.0.1", "port": 6001},
                {"broker_id": "broker_2", "host": "127.0.0.1", "port": 6002},
                {"broker_id": "broker_3", "host": "127.0.0.1", "port": 6003},
            ],
        },
        {
            "broker_id": "broker_3",
            "host": "127.0.0.1",
            "port": 6003,
            "neighbors": ["broker_2"],
            "all_brokers": [
                {"broker_id": "broker_1", "host": "127.0.0.1", "port": 6001},
                {"broker_id": "broker_2", "host": "127.0.0.1", "port": 6002},
                {"broker_id": "broker_3", "host": "127.0.0.1", "port": 6003},
            ],
        },
    ]

    subscribers = []
    for index, count in enumerate(subscription_counts, start=1):
        subscribers.append(
            {
                "subscriber_id": f"sub_{index}",
                "host": "127.0.0.1",
                "port": 7000 + index,
                "subscription_file": "data-generator/subscriptions_eq_25.txt",
                "subscription_count": count,
                "subscription_offset": subscription_offsets[index - 1],
                "random_seed": 100 + index,
            }
        )

    publishers = [
        {
            "publisher_id": "pub_1",
            "publication_file": "data-generator/publications.txt",
            "publication_count": 1000,
            "publication_offset": 0,
            "duration_seconds": 180,
            "publish_interval_seconds": 0.2,
            "repeat_publications": False,
            "send_timeout_seconds": 0.5,
            "random_seed": 201,
        },
        {
            "publisher_id": "pub_2",
            "publication_file": "data-generator/publications.txt",
            "publication_count": 1000,
            "publication_offset": 1000,
            "duration_seconds": 180,
            "publish_interval_seconds": 0.2,
            "repeat_publications": False,
            "send_timeout_seconds": 0.5,
            "random_seed": 202,
        },
    ]

    return {
        "output_dir": "results",
        "subscription_file": "data-generator/subscriptions_eq_25.txt",
        "publication_file": "data-generator/publications.txt",
        "distribution_wait_seconds": 2,
        "post_publish_wait_seconds": 0,
        "publisher_shutdown_grace_seconds": 3,
        "results_json": "system_results.json",
        "results_csv": "system_results.csv",
        "brokers": brokers,
        "subscribers": subscribers,
        "publishers": publishers,
    }


async def run_system(config_path=None):
    config = load_config(config_path) if config_path else build_default_config()
    runner = SystemRunner(config)
    return await runner.run()


def main():
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

    parser = argparse.ArgumentParser(description="Run the full publish/subscribe system.")
    parser.add_argument(
        "--config",
        help="Path to the system JSON configuration file. If omitted, a default setup is used.",
    )
    args = parser.parse_args()

    asyncio.run(run_system(args.config))


if __name__ == "__main__":
    main()
