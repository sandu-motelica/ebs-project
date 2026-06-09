import argparse
import asyncio
import hashlib
import json
from dataclasses import dataclass

from common.matcher import match_subscription
from common.protocol import (
    BROKER_FAILED,
    NOTIFICATION,
    PUBLICATION,
    REGISTER_SUBSCRIBER,
    REPLICA_SUBSCRIPTION,
    SUBSCRIPTION,
    build_broker_failed_message,
    build_notification_message,
    build_publication_message,
    build_register_subscriber,
    build_replica_subscription_message,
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


class Broker:
    def __init__(
        self,
        broker_id,
        host,
        port,
        neighbors,
        all_brokers,
        max_concurrent_sends=32,
    ):
        self.broker_id = broker_id
        self.host = host
        self.port = port

        self.all_brokers = sorted(all_brokers, key=lambda endpoint: endpoint.broker_id)
        self.brokers_by_id = {
            endpoint.broker_id: endpoint for endpoint in self.all_brokers
        }
        self.neighbors = [self._resolve_neighbor(neighbor) for neighbor in neighbors]

        self.local_subscriptions = {}
        self.known_subscribers = {}
        self.processed_publications = set()
        self.forwarded_registrations = set()
        self.subscription_routing_log = []
        self.publication_routing_log = []
        self.max_concurrent_sends = max_concurrent_sends
        self.send_semaphore = asyncio.Semaphore(max_concurrent_sends)
        self.connection_pool = {}
        self.connection_pool_lock = asyncio.Lock()

        self.replica_subscriptions = {}
        self.failed_brokers = set()

        self.server = None
        self._client_tasks = set()

    @classmethod
    def from_config(cls, config):
        all_brokers = [
            BrokerEndpoint(
                broker_id=entry["broker_id"],
                host=entry["host"],
                port=entry["port"],
            )
            for entry in config["all_brokers"]
        ]
        return cls(
            broker_id=config["broker_id"],
            host=config["host"],
            port=config["port"],
            neighbors=config.get("neighbors", []),
            all_brokers=all_brokers,
            max_concurrent_sends=config.get("max_concurrent_sends", 32),
        )

    def _resolve_neighbor(self, neighbor):
        if isinstance(neighbor, BrokerEndpoint):
            return neighbor

        if isinstance(neighbor, str):
            if neighbor not in self.brokers_by_id:
                raise ValueError(f"Unknown neighbor broker: {neighbor!r}")
            return self.brokers_by_id[neighbor]

        if isinstance(neighbor, dict):
            broker_id = neighbor["broker_id"]
            return BrokerEndpoint(
                broker_id=broker_id,
                host=neighbor["host"],
                port=neighbor["port"],
            )

        raise ValueError(f"Unsupported neighbor definition: {neighbor!r}")

    async def start(self):
        self.server = await asyncio.start_server(
            self.handle_client,
            self.host,
            self.port,
            backlog=512,
        )
        print(f"[{self.broker_id}] listening on {self.host}:{self.port}")

    async def serve_forever(self):
        if self.server is None:
            await self.start()

        async with self.server:
            await self.server.serve_forever()

    async def stop(self):
        for task in list(self._client_tasks):
            task.cancel()
        if self._client_tasks:
            await asyncio.gather(*self._client_tasks, return_exceptions=True)
        self._client_tasks.clear()

        await self.close_all_outbound_connections()

        if self.server is None:
            return

        self.server.close()
        await self.server.wait_closed()
        self.server = None

    async def handle_client(self, reader, writer):
        current_task = asyncio.current_task()
        self._client_tasks.add(current_task)
        peer_name = writer.get_extra_info("peername")

        try:
            while True:
                message = await read_message(reader)
                if message is None:
                    break
                await self.handle_message(message)
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            print(f"[{self.broker_id}] error while handling {peer_name}: {exc}")
        finally:
            await close_writer(writer)
            self._client_tasks.discard(current_task)

    async def handle_message(self, message):
        message_type = message["type"]

        if message_type == REGISTER_SUBSCRIBER:
            self.handle_register_subscriber(message)
            return

        if message_type == SUBSCRIPTION:
            await self.handle_subscription(message)
            return

        if message_type == PUBLICATION:
            await self.handle_publication(message)
            return

        if message_type == REPLICA_SUBSCRIPTION:
            self.handle_replica_subscription(message)
            return

        if message_type == BROKER_FAILED:
            await self.handle_broker_failed(message)
            return

        if message_type == NOTIFICATION:
            raise ValueError("Brokers should not receive NOTIFICATION messages")

        raise ValueError(f"Unsupported message type: {message_type!r}")

    def handle_register_subscriber(self, message):
        subscriber_id = message["subscriber_id"]
        self.known_subscribers[subscriber_id] = {
            "host": message["host"],
            "port": message["port"],
        }
        print(
            f"[{self.broker_id}] registered subscriber {subscriber_id}"
            f" at {message['host']}:{message['port']}"
        )

    async def handle_subscription(self, message):
        subscriber_id = message["subscriber_id"]
        subscription_id = message["subscription_id"]
        entry_broker_id = message.get("entry_broker_id") or self.broker_id
        target_broker_id = message.get("target_broker_id") or self.choose_target_broker(
            subscriber_id,
            subscription_id,
        )
        route_path = self.extend_route_path(message.get("route_path"))

        if target_broker_id == self.broker_id:
            self.store_subscription(
                message,
                entry_broker_id=entry_broker_id,
                target_broker_id=target_broker_id,
                route_path=route_path,
            )
            self.log_subscription_routing(
                subscription_id=subscription_id,
                subscriber_id=subscriber_id,
                entry_broker_id=entry_broker_id,
                target_broker_id=target_broker_id,
                action="stored",
            )
            asyncio.create_task(self.send_subscription_replica(message))
            return

        await self.forward_subscriber_registration(subscriber_id, target_broker_id)

        forwarded_message = build_subscription_message(
            subscriber_id=subscriber_id,
            subscription_id=subscription_id,
            subscription=[tuple(condition) for condition in message["subscription"]],
            target_broker_id=target_broker_id,
            entry_broker_id=entry_broker_id,
            route_path=route_path,
        )
        await self.send_to_broker(target_broker_id, forwarded_message)
        self.log_subscription_routing(
            subscription_id=subscription_id,
            subscriber_id=subscriber_id,
            entry_broker_id=entry_broker_id,
            target_broker_id=target_broker_id,
            action="routed",
        )

    def choose_target_broker(self, subscriber_id, subscription_id):
        routing_key = f"{subscriber_id}:{subscription_id}".encode("utf-8")
        digest = hashlib.sha256(routing_key).hexdigest()
        index = int(digest, 16) % len(self.all_brokers)
        return self.all_brokers[index].broker_id

    def extend_route_path(self, route_path):
        updated_route_path = list(route_path or [])
        if not updated_route_path or updated_route_path[-1] != self.broker_id:
            updated_route_path.append(self.broker_id)
        return updated_route_path

    async def forward_subscriber_registration(self, subscriber_id, target_broker_id):
        announcement_key = (subscriber_id, target_broker_id)
        if announcement_key in self.forwarded_registrations:
            return

        subscriber_info = self.known_subscribers.get(subscriber_id)
        if subscriber_info is None:
            raise ValueError(
                f"Subscriber {subscriber_id!r} must register before sending subscriptions"
            )

        register_message = build_register_subscriber(
            subscriber_id,
            subscriber_info["host"],
            subscriber_info["port"],
        )
        try:
            await self.send_to_broker(target_broker_id, register_message)
        except (ConnectionError, OSError) as exc:
            print(
                f"[{self.broker_id}] could not forward subscriber registration for "
                f"{subscriber_id} to {target_broker_id}: {exc}"
            )
            return
        self.forwarded_registrations.add(announcement_key)

    def store_subscription(
        self,
        message,
        entry_broker_id,
        target_broker_id,
        route_path,
    ):
        self.local_subscriptions[message["subscription_id"]] = {
            "subscriber_id": message["subscriber_id"],
            "conditions": [tuple(condition) for condition in message["subscription"]],
            "entry_broker_id": entry_broker_id,
            "target_broker_id": target_broker_id,
            "route_path": list(route_path),
        }

    def log_subscription_routing(
        self,
        subscription_id,
        subscriber_id,
        entry_broker_id,
        target_broker_id,
        action,
    ):
        routing_event = {
            "subscription_id": subscription_id,
            "subscriber_id": subscriber_id,
            "received_by": self.broker_id,
            "entry_broker_id": entry_broker_id,
            "target_broker_id": target_broker_id,
            "action": action,
        }
        self.subscription_routing_log.append(routing_event)

        if action == "stored":
            print(
                f"Subscription {subscription_id} received by {entry_broker_id}, "
                f"stored on {self.broker_id}"
            )
            return

        print(
            f"Subscription {subscription_id} received by {entry_broker_id}, "
            f"routed to {target_broker_id} by {self.broker_id}"
        )

    def choose_replica_broker(self):
        my_index = next(
            i for i, b in enumerate(self.all_brokers)
            if b.broker_id == self.broker_id
        )
        replica_index = (my_index + 1) % len(self.all_brokers)
        candidate = self.all_brokers[replica_index]
        if candidate.broker_id == self.broker_id:
            return None
        return candidate.broker_id

    async def send_subscription_replica(self, message):
        replica_broker_id = self.choose_replica_broker()
        if replica_broker_id is None or replica_broker_id in self.failed_brokers:
            return

        subscriber_info = self.known_subscribers.get(message["subscriber_id"])
        if subscriber_info is None:
            return

        replica_msg = build_replica_subscription_message(
            subscriber_id=message["subscriber_id"],
            subscription_id=message["subscription_id"],
            subscription=[tuple(c) for c in message["subscription"]],
            source_broker_id=self.broker_id,
            subscriber_host=subscriber_info["host"],
            subscriber_port=subscriber_info["port"],
        )
        try:
            await self.send_to_broker(replica_broker_id, replica_msg)
        except (ConnectionError, OSError) as exc:
            print(
                f"[{self.broker_id}] failed to replicate {message['subscription_id']}"
                f" to {replica_broker_id}: {exc}"
            )

    def handle_replica_subscription(self, message):
        subscription_id = message["subscription_id"]
        self.replica_subscriptions[subscription_id] = {
            "subscriber_id": message["subscriber_id"],
            "conditions": [tuple(c) for c in message["subscription"]],
            "source_broker_id": message["source_broker_id"],
            "subscriber_host": message["subscriber_host"],
            "subscriber_port": message["subscriber_port"],
        }

    async def handle_broker_failed(self, message):
        failed_id = message["failed_broker_id"]
        if failed_id in self.failed_brokers:
            return
        print(
            f"[{self.broker_id}] notified that broker {failed_id} has failed"
            f" (detected by {message['detected_by']})"
        )
        self.failed_brokers.add(failed_id)
        self.activate_replicas_for_broker(failed_id)

    def activate_replicas_for_broker(self, failed_broker_id):
        to_activate = [
            (sid, data)
            for sid, data in self.replica_subscriptions.items()
            if data["source_broker_id"] == failed_broker_id
        ]
        for subscription_id, data in to_activate:
            self.local_subscriptions[subscription_id] = {
                "subscriber_id": data["subscriber_id"],
                "conditions": data["conditions"],
                "entry_broker_id": failed_broker_id,
                "target_broker_id": self.broker_id,
                "route_path": [failed_broker_id, self.broker_id],
            }
            if data["subscriber_id"] not in self.known_subscribers:
                self.known_subscribers[data["subscriber_id"]] = {
                    "host": data["subscriber_host"],
                    "port": data["subscriber_port"],
                }
            del self.replica_subscriptions[subscription_id]

        if to_activate:
            print(
                f"[{self.broker_id}] activated {len(to_activate)} replica subscriptions"
                f" from failed broker {failed_broker_id}"
            )

    async def on_broker_failure_detected(self, failed_broker_id):
        if failed_broker_id in self.failed_brokers:
            return
        print(
            f"[{self.broker_id}] detected that broker {failed_broker_id} has failed"
        )
        self.failed_brokers.add(failed_broker_id)
        self.activate_replicas_for_broker(failed_broker_id)
        await self.broadcast_broker_failure(failed_broker_id)

    async def broadcast_broker_failure(self, failed_broker_id):
        msg = build_broker_failed_message(failed_broker_id, self.broker_id)
        for broker in self.all_brokers:
            if broker.broker_id == self.broker_id:
                continue
            if broker.broker_id in self.failed_brokers:
                continue
            try:
                await self.send_to_address(broker.host, broker.port, msg)
            except (ConnectionError, OSError):
                pass

    async def handle_publication(self, message):
        publication_id = message["publication_id"]
        if publication_id in self.processed_publications:
            print(f"[{self.broker_id}] skipping already processed publication {publication_id}")
            return

        self.processed_publications.add(publication_id)

        visited_brokers = list(message.get("visited_brokers", []))
        if self.broker_id not in visited_brokers:
            visited_brokers.append(self.broker_id)

        print(
            f"[{self.broker_id}] processing publication {publication_id} "
            f"with visited_brokers={visited_brokers}"
        )

        local_matches = await self.process_local_matches(
            publication_id,
            message["created_at"],
            message["publication"],
        )
        await self.forward_publication(
            publication_id,
            message["created_at"],
            message["publication"],
            visited_brokers,
            message.get("publisher_id"),
            local_matches,
        )

    async def process_local_matches(self, publication_id, created_at, publication):
        matches_by_subscriber = {}
        total_matches = 0

        for subscription_id, subscription_data in self.local_subscriptions.items():
            if not match_subscription(publication, subscription_data["conditions"]):
                continue

            subscriber_id = subscription_data["subscriber_id"]
            matches_by_subscriber.setdefault(subscriber_id, []).append(subscription_id)
            total_matches += 1

        notification_tasks = [
            self.notify_subscriber_matches(
                subscriber_id,
                subscription_ids,
                publication_id,
                created_at,
                publication,
            )
            for subscriber_id, subscription_ids in matches_by_subscriber.items()
        ]

        if notification_tasks:
            await asyncio.gather(*notification_tasks)
        print(
            f"[{self.broker_id}] matched publication {publication_id} "
            f"against {len(self.local_subscriptions)} local subscriptions "
            f"and found {total_matches} matches"
        )
        return total_matches

    async def notify_subscriber_matches(
        self,
        subscriber_id,
        subscription_ids,
        publication_id,
        created_at,
        publication,
    ):
        subscriber_info = self.known_subscribers.get(subscriber_id)
        if subscriber_info is None:
            print(
                f"[{self.broker_id}] missing contact info for subscriber {subscriber_id}"
            )
            return

        try:
            async with self.send_semaphore:
                connection_key = (subscriber_info["host"], subscriber_info["port"])
                connection = await self.get_or_create_connection(connection_key)
                try:
                    async with connection["lock"]:
                        for subscription_id in subscription_ids:
                            notification = build_notification_message(
                                publication_id,
                                subscription_id,
                                created_at,
                                publication,
                            )
                            await send_message(connection["writer"], notification)
                except (ConnectionError, OSError, RuntimeError):
                    await self.drop_connection(connection_key)
                    raise
        except (ConnectionError, OSError) as exc:
            print(
                f"[{self.broker_id}] failed to notify subscriber {subscriber_id} "
                f"for {publication_id} across {len(subscription_ids)} matches: {exc}"
            )
            return

        if len(subscription_ids) <= 5:
            for subscription_id in subscription_ids:
                print(
                    f"[{self.broker_id}] delivered {publication_id}"
                    f" to subscriber {subscriber_id} via {subscription_id}"
                )
            return

        print(
            f"[{self.broker_id}] delivered {publication_id} to subscriber "
            f"{subscriber_id} for {len(subscription_ids)} matching subscriptions"
        )

    async def send_to_address(self, host, port, message):
        async with self.send_semaphore:
            connection_key = (host, port)
            connection = await self.get_or_create_connection(connection_key)
            try:
                async with connection["lock"]:
                    await send_message(connection["writer"], message)
            except (ConnectionError, OSError, RuntimeError):
                await self.drop_connection(connection_key)
                raise

    async def forward_publication(
        self,
        publication_id,
        created_at,
        publication,
        visited_brokers,
        publisher_id,
        local_matches,
    ):
        forward_tasks = []
        forwarded_to = []
        has_failed_neighbor = False

        for neighbor in self.neighbors:
            if neighbor.broker_id in visited_brokers:
                continue
            if neighbor.broker_id in self.failed_brokers:
                has_failed_neighbor = True
                continue

            forwarded_message = build_publication_message(
                publication_id,
                created_at,
                publication,
                visited_brokers,
                publisher_id=publisher_id,
            )
            forward_tasks.append(
                self.forward_to_neighbor(neighbor, forwarded_message, publication_id)
            )
            print(
                f"[{self.broker_id}] forwarding {publication_id}"
                f" to neighbor {neighbor.broker_id}"
            )
            forwarded_to.append(neighbor.broker_id)

        if has_failed_neighbor:
            for broker in self.all_brokers:
                if broker.broker_id == self.broker_id:
                    continue
                if broker.broker_id in visited_brokers:
                    continue
                if broker.broker_id in self.failed_brokers:
                    continue
                if broker.broker_id in forwarded_to:
                    continue
                forwarded_message = build_publication_message(
                    publication_id,
                    created_at,
                    publication,
                    visited_brokers,
                    publisher_id=publisher_id,
                )
                forward_tasks.append(
                    self.forward_to_neighbor(broker, forwarded_message, publication_id)
                )
                print(
                    f"[{self.broker_id}] alternative-routing {publication_id}"
                    f" directly to {broker.broker_id} (bypassing failed broker)"
                )
                forwarded_to.append(broker.broker_id)

        self.publication_routing_log.append(
            {
                "publication_id": publication_id,
                "broker_id": self.broker_id,
                "visited_brokers": list(visited_brokers),
                "forwarded_to": forwarded_to,
                "local_matches": local_matches,
            }
        )

        if not forwarded_to:
            print(
                f"[{self.broker_id}] publication {publication_id} stops here "
                f"(no unvisited neighbors)"
            )

        if forward_tasks:
            failed_before = set(self.failed_brokers)
            await asyncio.gather(*forward_tasks)

            newly_failed = self.failed_brokers - failed_before
            if newly_failed:
                retry_tasks = []
                for broker in self.all_brokers:
                    if broker.broker_id == self.broker_id:
                        continue
                    if broker.broker_id in visited_brokers:
                        continue
                    if broker.broker_id in self.failed_brokers:
                        continue
                    if broker.broker_id in forwarded_to:
                        continue
                    retry_msg = build_publication_message(
                        publication_id,
                        created_at,
                        publication,
                        visited_brokers,
                        publisher_id=publisher_id,
                    )
                    retry_tasks.append(
                        self.forward_to_neighbor(broker, retry_msg, publication_id)
                    )
                    print(
                        f"[{self.broker_id}] retry-routing {publication_id}"
                        f" to {broker.broker_id} after detecting failure"
                    )
                    forwarded_to.append(broker.broker_id)
                if retry_tasks:
                    await asyncio.gather(*retry_tasks)

    async def forward_to_neighbor(self, neighbor, message, publication_id):
        try:
            await self.send_to_address(
                neighbor.host,
                neighbor.port,
                message,
            )
        except (ConnectionError, OSError) as exc:
            print(
                f"[{self.broker_id}] failed to forward {publication_id} "
                f"to {neighbor.broker_id}: {exc}"
            )
            await self.on_broker_failure_detected(neighbor.broker_id)

    async def send_to_broker(self, broker_id, message):
        if broker_id not in self.brokers_by_id:
            raise ValueError(f"Unknown target broker: {broker_id!r}")

        endpoint = self.brokers_by_id[broker_id]
        await self.send_to_address(endpoint.host, endpoint.port, message)

    async def get_or_create_connection(self, connection_key):
        async with self.connection_pool_lock:
            connection = self.connection_pool.get(connection_key)
            if connection is not None and not connection["writer"].is_closing():
                return connection

            host, port = connection_key
            reader, writer = await asyncio.open_connection(host, port)
            connection = {
                "reader": reader,
                "writer": writer,
                "lock": asyncio.Lock(),
            }
            self.connection_pool[connection_key] = connection
            return connection

    async def drop_connection(self, connection_key):
        async with self.connection_pool_lock:
            connection = self.connection_pool.pop(connection_key, None)

        if connection is None:
            return

        await close_writer(connection["writer"])

    async def close_all_outbound_connections(self):
        async with self.connection_pool_lock:
            connections = list(self.connection_pool.values())
            self.connection_pool.clear()

        for connection in connections:
            await close_writer(connection["writer"])



def load_config(config_path):
    with open(config_path, "r", encoding="utf-8") as config_file:
        return json.load(config_file)


async def run_broker(config_path):
    broker = Broker.from_config(load_config(config_path))
    await broker.start()
    await broker.serve_forever()


def main():
    parser = argparse.ArgumentParser(description="Run a broker node.")
    parser.add_argument(
        "--config",
        required=True,
        help="Path to the broker JSON configuration file.",
    )
    args = parser.parse_args()

    asyncio.run(run_broker(args.config))


if __name__ == "__main__":
    main()
