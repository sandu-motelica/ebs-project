import argparse
import asyncio
import csv
import json
import multiprocessing
import shutil
import sys
import time
from dataclasses import dataclass
from datetime import datetime
from datetime import timezone
from pathlib import Path

from broker import Broker
from publisher import Publisher
from subscriber import Subscriber


IN_PROCESS_MODE = "inprocess"
MULTIPROCESS_MODE = "multiprocess"


def split_counts(total, parts):
    base = total // parts
    remainder = total % parts
    return [base + (1 if index < remainder else 0) for index in range(parts)]


def configure_event_loop_policy():
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())


def write_json_file(path, payload):
    output_path = Path(path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as output_file:
        json.dump(payload, output_file, indent=2)


async def wait_for_shutdown_event(shutdown_event):
    await asyncio.to_thread(shutdown_event.wait)


def run_broker_process(config, stats_path, state_proxy, ready_event, shutdown_event):
    configure_event_loop_policy()

    async def runner():
        broker = Broker.from_config(config)
        broker.runtime_state = state_proxy

        try:
            await broker.start()
            broker.publish_runtime_state()
            ready_event.set()
            await wait_for_shutdown_event(shutdown_event)
        finally:
            try:
                await broker.stop()
            finally:
                broker.publish_runtime_state()
                write_json_file(stats_path, broker.export_stats())

    asyncio.run(runner())


def run_subscriber_process(config, stats_path, ready_event, shutdown_event):
    configure_event_loop_policy()

    async def runner():
        subscriber = Subscriber.from_config(config)

        try:
            await subscriber.bootstrap()
            ready_event.set()
            await wait_for_shutdown_event(shutdown_event)
        finally:
            try:
                await subscriber.stop()
            finally:
                write_json_file(stats_path, subscriber.export_stats())

    asyncio.run(runner())


def run_publisher_process(config, stats_path, ready_event):
    configure_event_loop_policy()

    async def runner():
        publisher = Publisher.from_config(config)

        try:
            ready_event.set()
            await publisher.publish_stream()
        finally:
            write_json_file(stats_path, publisher.export_stats())

    asyncio.run(runner())


@dataclass
class ManagedNodeProcess:
    node_id: str
    role: str
    process: object
    stats_path: Path
    ready_event: object = None
    shutdown_event: object = None
    state_proxy: object = None


@dataclass
class BrokerProcessState:
    broker_id: str
    local_subscription_count: object
    known_subscribers_count: object
    processed_publication_count: object


class SystemRunner:
    def __init__(self, config):
        self.config = config
        self.node_execution_mode = config.get("node_execution_mode", MULTIPROCESS_MODE)
        if self.node_execution_mode not in {IN_PROCESS_MODE, MULTIPROCESS_MODE}:
            raise ValueError(
                "node_execution_mode must be either "
                f"{IN_PROCESS_MODE!r} or {MULTIPROCESS_MODE!r}"
            )

        self.output_dir = Path(config.get("output_dir", "results"))
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.runtime_dir = self.output_dir / f"_runtime_{int(time.time() * 1000)}"

        self.brokers = []
        self.subscribers = []
        self.publishers = []
        self.broker_processes = []
        self.subscriber_processes = []
        self.publisher_processes = []
        self.collected_process_stats = None

        self.process_context = None

        self.setup_started_at = None
        self.feed_started_at = None
        self.feed_ended_at = None
        self.experiment_ended_at = None

    def get_broker_configs(self):
        overlay_topology = [
            {
                "broker_id": broker["broker_id"],
                "neighbors": list(broker.get("neighbors", [])),
            }
            for broker in self.config["brokers"]
        ]

        broker_configs = []
        for entry in self.config["brokers"]:
            broker_config = dict(entry)
            broker_config["overlay_topology"] = overlay_topology
            broker_configs.append(broker_config)

        return broker_configs

    def get_subscriber_configs(self):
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
            subscriber_entries.append(subscriber_config)

        return subscriber_entries

    def get_publisher_configs(self):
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
            publisher_entries.append(publisher_config)

        return publisher_entries

    def build_brokers(self):
        self.brokers = [Broker.from_config(entry) for entry in self.get_broker_configs()]
        return self.brokers

    def build_subscribers(self):
        self.subscribers = [
            Subscriber.from_config(entry) for entry in self.get_subscriber_configs()
        ]
        return self.subscribers

    def build_publishers(self):
        self.publishers = [
            Publisher.from_config(entry) for entry in self.get_publisher_configs()
        ]
        return self.publishers

    def ensure_process_runtime(self):
        if self.process_context is not None:
            return

        self.runtime_dir.mkdir(parents=True, exist_ok=True)
        self.process_context = multiprocessing.get_context("spawn")

    async def start_brokers(self):
        if self.node_execution_mode == IN_PROCESS_MODE:
            for broker in self.brokers:
                await broker.start()
            return

        self.ensure_process_runtime()
        self.broker_processes = []

        for broker_config in self.get_broker_configs():
            broker_id = broker_config["broker_id"]
            ready_event = self.process_context.Event()
            shutdown_event = self.process_context.Event()
            state_proxy = BrokerProcessState(
                broker_id=broker_id,
                local_subscription_count=self.process_context.Value("i", 0),
                known_subscribers_count=self.process_context.Value("i", 0),
                processed_publication_count=self.process_context.Value("i", 0),
            )
            stats_path = self.runtime_dir / f"{broker_id}_broker_stats.json"
            process = self.process_context.Process(
                target=run_broker_process,
                args=(
                    broker_config,
                    str(stats_path),
                    state_proxy,
                    ready_event,
                    shutdown_event,
                ),
                name=f"{broker_id}_process",
            )
            process.start()
            self.broker_processes.append(
                ManagedNodeProcess(
                    node_id=broker_id,
                    role="broker",
                    process=process,
                    stats_path=stats_path,
                    ready_event=ready_event,
                    shutdown_event=shutdown_event,
                    state_proxy=state_proxy,
                )
            )

        await self.wait_for_node_readiness(
            self.broker_processes,
            timeout_seconds=self.config.get("broker_startup_timeout_seconds", 15),
            label="broker startup",
        )

    async def start_subscribers(self):
        if self.node_execution_mode == IN_PROCESS_MODE:
            for subscriber in self.subscribers:
                await subscriber.bootstrap()
            return

        self.ensure_process_runtime()
        self.subscriber_processes = []

        for subscriber_config in self.get_subscriber_configs():
            subscriber_id = subscriber_config["subscriber_id"]
            ready_event = self.process_context.Event()
            shutdown_event = self.process_context.Event()
            stats_path = self.runtime_dir / f"{subscriber_id}_subscriber_stats.json"
            process = self.process_context.Process(
                target=run_subscriber_process,
                args=(
                    subscriber_config,
                    str(stats_path),
                    ready_event,
                    shutdown_event,
                ),
                name=f"{subscriber_id}_process",
            )
            process.start()
            self.subscriber_processes.append(
                ManagedNodeProcess(
                    node_id=subscriber_id,
                    role="subscriber",
                    process=process,
                    stats_path=stats_path,
                    ready_event=ready_event,
                    shutdown_event=shutdown_event,
                )
            )

        await self.wait_for_node_readiness(
            self.subscriber_processes,
            timeout_seconds=self.config.get("subscriber_startup_timeout_seconds", 60),
            label="subscriber bootstrap",
        )

    def get_expected_subscription_total(self):
        total = 0
        for entry in self.config["subscribers"]:
            subscription_count = entry.get("subscription_count")
            if subscription_count is not None:
                total += subscription_count
                continue

            subscription_offset = entry.get("subscription_offset", 0)
            with open(entry["subscription_file"], "r", encoding="utf-8") as input_file:
                lines = input_file.read().splitlines()
            total += max(0, len(lines) - subscription_offset)

        return total

    def get_stored_subscription_total(self):
        if self.node_execution_mode == IN_PROCESS_MODE:
            return sum(len(broker.local_subscriptions) for broker in self.brokers)

        return sum(
            int(node.state_proxy.local_subscription_count.value)
            for node in self.broker_processes
        )

    async def wait_for_subscription_distribution(self):
        expected_total = self.get_expected_subscription_total()
        timeout_seconds = self.config.get("subscription_distribution_timeout_seconds", 60)
        poll_interval_seconds = self.config.get("subscription_distribution_poll_seconds", 0.25)

        start_time = asyncio.get_running_loop().time()
        while True:
            stored_total = self.get_stored_subscription_total()
            if stored_total >= expected_total:
                print(f"All subscriptions distributed: {stored_total}/{expected_total}")
                return

            self.ensure_processes_alive(
                self.broker_processes if self.node_execution_mode == MULTIPROCESS_MODE else []
            )
            self.ensure_processes_alive(
                self.subscriber_processes if self.node_execution_mode == MULTIPROCESS_MODE else []
            )

            elapsed = asyncio.get_running_loop().time() - start_time
            if elapsed >= timeout_seconds:
                raise TimeoutError(
                    "Timed out while waiting for subscription distribution "
                    f"({stored_total}/{expected_total} stored)"
                )

            await asyncio.sleep(poll_interval_seconds)

    async def run_publishers(self):
        if self.node_execution_mode == IN_PROCESS_MODE:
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
            return

        self.ensure_process_runtime()
        self.publisher_processes = []
        publisher_configs = self.get_publisher_configs()
        if not publisher_configs:
            return

        for publisher_config in publisher_configs:
            publisher_id = publisher_config["publisher_id"]
            ready_event = self.process_context.Event()
            stats_path = self.runtime_dir / f"{publisher_id}_publisher_stats.json"
            process = self.process_context.Process(
                target=run_publisher_process,
                args=(publisher_config, str(stats_path), ready_event),
                name=f"{publisher_id}_process",
            )
            process.start()
            self.publisher_processes.append(
                ManagedNodeProcess(
                    node_id=publisher_id,
                    role="publisher",
                    process=process,
                    stats_path=stats_path,
                    ready_event=ready_event,
                )
            )

        await self.wait_for_node_readiness(
            self.publisher_processes,
            timeout_seconds=self.config.get("publisher_startup_timeout_seconds", 15),
            label="publisher startup",
        )

        max_duration = max(
            publisher_config["duration_seconds"] for publisher_config in publisher_configs
        )
        shutdown_grace_seconds = self.config.get("publisher_shutdown_grace_seconds", 3)

        try:
            await self.wait_for_process_exit(
                self.publisher_processes,
                timeout_seconds=max_duration + shutdown_grace_seconds,
                label="publisher completion",
            )
        except TimeoutError:
            print(
                "Publisher phase exceeded its allowed wall-clock window; "
                "terminating remaining publisher processes."
            )
            await self.force_stop_processes(self.publisher_processes, timeout_seconds=2)
            raise

    async def wait_for_node_readiness(self, nodes, timeout_seconds, label):
        if not nodes:
            return

        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout_seconds

        while True:
            self.ensure_processes_alive(nodes)

            not_ready = [
                node.node_id
                for node in nodes
                if node.ready_event is not None and not node.ready_event.is_set()
            ]
            if not not_ready:
                return

            if loop.time() >= deadline:
                raise TimeoutError(
                    f"Timed out while waiting for {label}: {', '.join(not_ready)}"
                )

            await asyncio.sleep(0.1)

    async def wait_for_process_exit(
        self,
        nodes,
        timeout_seconds,
        label,
        allow_nonzero_exit=False,
    ):
        if not nodes:
            return

        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout_seconds

        while True:
            self.ensure_processes_alive(
                nodes,
                allow_exited=True,
                allow_nonzero_exit=allow_nonzero_exit,
            )

            alive_nodes = [node.node_id for node in nodes if node.process.is_alive()]
            if not alive_nodes:
                await asyncio.gather(
                    *(asyncio.to_thread(node.process.join, 0) for node in nodes)
                )
                return

            if loop.time() >= deadline:
                raise TimeoutError(
                    f"Timed out while waiting for {label}: {', '.join(alive_nodes)}"
                )

            await asyncio.sleep(0.1)

    def ensure_processes_alive(
        self,
        nodes,
        allow_exited=False,
        allow_nonzero_exit=False,
    ):
        for node in nodes:
            exit_code = node.process.exitcode
            if exit_code is None:
                continue
            if allow_nonzero_exit:
                continue
            if allow_exited and exit_code == 0:
                continue
            raise RuntimeError(
                f"{node.role} process {node.node_id} exited unexpectedly with code {exit_code}"
            )

    async def stop_all(self):
        shutdown_timeout_seconds = self.config.get("node_shutdown_timeout_seconds", 5)

        if self.node_execution_mode == IN_PROCESS_MODE:
            for broker in self.brokers:
                try:
                    await asyncio.wait_for(broker.stop(), timeout=shutdown_timeout_seconds)
                except asyncio.TimeoutError:
                    print(f"Timed out while stopping broker {broker.broker_id}")
            for subscriber in self.subscribers:
                try:
                    await asyncio.wait_for(subscriber.stop(), timeout=shutdown_timeout_seconds)
                except asyncio.TimeoutError:
                    print(f"Timed out while stopping subscriber {subscriber.subscriber_id}")
            return

        await self.stop_managed_nodes(
            self.broker_processes,
            timeout_seconds=shutdown_timeout_seconds,
        )
        await self.stop_managed_nodes(
            self.subscriber_processes,
            timeout_seconds=shutdown_timeout_seconds,
        )
        await self.force_stop_processes(self.publisher_processes, timeout_seconds=1)

    async def stop_managed_nodes(self, nodes, timeout_seconds):
        live_nodes = [node for node in nodes if node.process.is_alive()]
        if not live_nodes:
            return

        for node in live_nodes:
            if node.shutdown_event is not None:
                node.shutdown_event.set()

        try:
            await self.wait_for_process_exit(
                live_nodes,
                timeout_seconds=timeout_seconds,
                label=f"{live_nodes[0].role} shutdown",
            )
        except TimeoutError:
            role = live_nodes[0].role
            print(
                f"Timed out while stopping {role} processes; "
                "terminating remaining processes."
            )
            await self.force_stop_processes(live_nodes, timeout_seconds=2)

    async def force_stop_processes(self, nodes, timeout_seconds):
        live_nodes = [node for node in nodes if node.process.is_alive()]
        for node in live_nodes:
            node.process.terminate()

        if not live_nodes:
            return

        await self.wait_for_process_exit(
            live_nodes,
            timeout_seconds=timeout_seconds,
            label="forced process termination",
            allow_nonzero_exit=True,
        )

    def build_collected_process_stats(self):
        if self.node_execution_mode == IN_PROCESS_MODE:
            return {
                "subscribers": {
                    subscriber.subscriber_id: subscriber.export_stats()
                    for subscriber in self.subscribers
                },
                "publishers": {
                    publisher.publisher_id: publisher.export_stats()
                    for publisher in self.publishers
                },
                "brokers": {
                    broker.broker_id: broker.export_stats() for broker in self.brokers
                },
            }

        return {
            "subscribers": self.load_node_stats(self.subscriber_processes),
            "publishers": self.load_node_stats(self.publisher_processes),
            "brokers": self.load_node_stats(self.broker_processes),
        }

    def cleanup_runtime_dir(self):
        if self.node_execution_mode != MULTIPROCESS_MODE:
            return
        if not self.runtime_dir.exists():
            return
        shutil.rmtree(self.runtime_dir, ignore_errors=True)

    def close_managed_process_handles(self):
        for node_group in (
            self.broker_processes,
            self.subscriber_processes,
            self.publisher_processes,
        ):
            for node in node_group:
                close_process = getattr(node.process, "close", None)
                if close_process is None:
                    continue
                try:
                    close_process()
                except ValueError:
                    pass

    def load_node_stats(self, nodes):
        loaded_stats = {}
        for node in nodes:
            if not node.stats_path.exists():
                raise FileNotFoundError(
                    f"Expected stats file for {node.role} {node.node_id} at {node.stats_path}"
                )

            with open(node.stats_path, "r", encoding="utf-8") as stats_file:
                loaded_stats[node.node_id] = json.load(stats_file)

        return loaded_stats

    def collect_statistics(self):
        node_stats = self.collected_process_stats or self.build_collected_process_stats()
        subscriber_stats = node_stats["subscribers"]
        publisher_stats = node_stats["publishers"]
        broker_stats = node_stats["brokers"]

        total_notifications = sum(
            subscriber["received_notifications_total"]
            for subscriber in subscriber_stats.values()
        )
        total_latency_seconds = sum(
            subscriber["total_latency_seconds"] for subscriber in subscriber_stats.values()
        )
        distinct_publications = set()
        for subscriber in subscriber_stats.values():
            distinct_publications.update(subscriber["distinct_publications"])

        stats = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "subscription_file": self.config["subscription_file"],
            "publication_file": self.config["publication_file"],
            "node_execution_mode": self.node_execution_mode,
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
                subscriber["subscription_count"] for subscriber in subscriber_stats.values()
            ),
            "subscriber_subscription_counts": {
                subscriber_id: subscriber["subscription_count"]
                for subscriber_id, subscriber in subscriber_stats.items()
            },
            "subscriber_connected_brokers": {
                subscriber_id: subscriber["connected_broker"]
                for subscriber_id, subscriber in subscriber_stats.items()
            },
            "received_notifications_total": total_notifications,
            "received_notifications_outside_feed_window": 0,
            "distinct_publications_delivered": len(distinct_publications),
            "average_latency_ms": (
                (total_latency_seconds / total_notifications) * 1000
                if total_notifications
                else 0.0
            ),
            "publishers": {
                publisher_id: {
                    "connected_broker": publisher["connected_broker"],
                    "sent_count": publisher["sent_count"],
                    "duration_seconds": publisher["duration_seconds"],
                }
                for publisher_id, publisher in publisher_stats.items()
            },
            "brokers": {
                broker_id: {
                    "local_subscription_count": broker["local_subscription_count"],
                    "known_subscribers_count": broker["known_subscribers_count"],
                    "processed_publication_count": broker["processed_publication_count"],
                    "subscription_routing_events": broker["subscription_routing_events"],
                    "publication_routing_events": broker["publication_routing_events"],
                }
                for broker_id, broker in broker_stats.items()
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
            "node_execution_mode": stats["node_execution_mode"],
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
        if self.node_execution_mode == IN_PROCESS_MODE:
            self.build_brokers()
            self.build_subscribers()
            self.build_publishers()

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
            await self.run_publishers()
            self.feed_ended_at = time.time()

            post_publish_wait_seconds = self.config.get("post_publish_wait_seconds", 0)
            if post_publish_wait_seconds > 0:
                print(
                    f"Waiting {post_publish_wait_seconds} seconds for in-flight publications..."
                )
                await asyncio.sleep(post_publish_wait_seconds)
            self.experiment_ended_at = time.time()
        finally:
            print("Stopping system...")
            await self.stop_all()
            self.process_context = None

        self.collected_process_stats = self.build_collected_process_stats()
        self.close_managed_process_handles()
        stats = self.collect_statistics()
        json_path, csv_path = self.write_statistics(stats)
        self.cleanup_runtime_dir()

        print(f"Results written to {json_path}")
        print(f"Results written to {csv_path}")
        return stats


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
        "node_execution_mode": MULTIPROCESS_MODE,
        "distribution_wait_seconds": 2,
        "post_publish_wait_seconds": 0,
        "publisher_shutdown_grace_seconds": 3,
        "node_shutdown_timeout_seconds": 5,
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
    multiprocessing.freeze_support()
    configure_event_loop_policy()

    parser = argparse.ArgumentParser(description="Run the full publish/subscribe system.")
    parser.add_argument(
        "--config",
        help="Path to the system JSON configuration file. If omitted, a default setup is used.",
    )
    args = parser.parse_args()

    asyncio.run(run_system(args.config))


if __name__ == "__main__":
    main()
