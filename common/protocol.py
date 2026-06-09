import asyncio
import json
import struct

from common.messages_pb2 import FieldValue, Publication, PublicationMessage


REGISTER_SUBSCRIBER = "REGISTER_SUBSCRIBER"
SUBSCRIPTION = "SUBSCRIPTION"
PUBLICATION = "PUBLICATION"
NOTIFICATION = "NOTIFICATION"
REPLICA_SUBSCRIPTION = "REPLICA_SUBSCRIPTION"
BROKER_FAILED = "BROKER_FAILED"

PROTOBUF_MAGIC = b"\x00"

MESSAGE_TYPES = {
    REGISTER_SUBSCRIBER,
    SUBSCRIPTION,
    PUBLICATION,
    NOTIFICATION,
    REPLICA_SUBSCRIPTION,
    BROKER_FAILED,
}

REQUIRED_FIELDS = {
    REGISTER_SUBSCRIBER: {"type", "subscriber_id", "host", "port"},
    SUBSCRIPTION: {"type", "subscriber_id", "subscription_id", "subscription"},
    PUBLICATION: {"type", "publication_id", "created_at", "publication", "visited_brokers"},
    NOTIFICATION: {"type", "publication_id", "subscription_id", "created_at", "publication"},
    REPLICA_SUBSCRIPTION: {
        "type", "subscriber_id", "subscription_id", "subscription",
        "source_broker_id", "subscriber_host", "subscriber_port",
    },
    BROKER_FAILED: {"type", "failed_broker_id", "detected_by"},
}


def build_register_subscriber(subscriber_id, host, port):
    return {
        "type": REGISTER_SUBSCRIBER,
        "subscriber_id": subscriber_id,
        "host": host,
        "port": port,
    }


def build_subscription_message(
    subscriber_id,
    subscription_id,
    subscription,
    target_broker_id=None,
    entry_broker_id=None,
    route_path=None,
):
    message = {
        "type": SUBSCRIPTION,
        "subscriber_id": subscriber_id,
        "subscription_id": subscription_id,
        "subscription": [list(condition) for condition in subscription],
    }
    if target_broker_id is not None:
        message["target_broker_id"] = target_broker_id
    if entry_broker_id is not None:
        message["entry_broker_id"] = entry_broker_id
    if route_path is not None:
        message["route_path"] = list(route_path)
    return message


def build_publication_message(
    publication_id,
    created_at,
    publication,
    visited_brokers=None,
    publisher_id=None,
):
    message = {
        "type": PUBLICATION,
        "publication_id": publication_id,
        "created_at": created_at,
        "publication": publication,
        "visited_brokers": list(visited_brokers or []),
    }
    if publisher_id is not None:
        message["publisher_id"] = publisher_id
    return message


def build_notification_message(
    publication_id,
    subscription_id,
    created_at,
    publication,
):
    return {
        "type": NOTIFICATION,
        "publication_id": publication_id,
        "subscription_id": subscription_id,
        "created_at": created_at,
        "publication": publication,
    }


def build_replica_subscription_message(
    subscriber_id,
    subscription_id,
    subscription,
    source_broker_id,
    subscriber_host,
    subscriber_port,
):
    return {
        "type": REPLICA_SUBSCRIPTION,
        "subscriber_id": subscriber_id,
        "subscription_id": subscription_id,
        "subscription": [list(condition) for condition in subscription],
        "source_broker_id": source_broker_id,
        "subscriber_host": subscriber_host,
        "subscriber_port": subscriber_port,
    }


def build_broker_failed_message(failed_broker_id, detected_by):
    return {
        "type": BROKER_FAILED,
        "failed_broker_id": failed_broker_id,
        "detected_by": detected_by,
    }


def validate_message(message):
    if not isinstance(message, dict):
        raise ValueError("Protocol message must be a dictionary")

    message_type = message.get("type")
    if message_type not in MESSAGE_TYPES:
        raise ValueError(f"Unsupported message type: {message_type!r}")

    missing_fields = REQUIRED_FIELDS[message_type] - set(message.keys())
    if missing_fields:
        raise ValueError(
            f"Message of type {message_type!r} is missing fields: {sorted(missing_fields)}"
        )

    if message_type == REGISTER_SUBSCRIBER:
        if not isinstance(message["port"], int):
            raise ValueError("REGISTER_SUBSCRIBER.port must be an integer")

    if message_type == SUBSCRIPTION:
        if not isinstance(message["subscription"], list):
            raise ValueError("SUBSCRIPTION.subscription must be a list")
        if "target_broker_id" in message and not isinstance(message["target_broker_id"], str):
            raise ValueError("SUBSCRIPTION.target_broker_id must be a string")
        if "entry_broker_id" in message and not isinstance(message["entry_broker_id"], str):
            raise ValueError("SUBSCRIPTION.entry_broker_id must be a string")
        if "route_path" in message and not isinstance(message["route_path"], list):
            raise ValueError("SUBSCRIPTION.route_path must be a list")

    if message_type == PUBLICATION:
        if not isinstance(message["publication"], dict):
            raise ValueError("PUBLICATION.publication must be a dictionary")
        if not isinstance(message["visited_brokers"], list):
            raise ValueError("PUBLICATION.visited_brokers must be a list")
        if "publisher_id" in message and not isinstance(message["publisher_id"], str):
            raise ValueError("PUBLICATION.publisher_id must be a string")

    if message_type == NOTIFICATION:
        if not isinstance(message["publication"], dict):
            raise ValueError("NOTIFICATION.publication must be a dictionary")

    if message_type == REPLICA_SUBSCRIPTION:
        if not isinstance(message["subscription"], list):
            raise ValueError("REPLICA_SUBSCRIPTION.subscription must be a list")
        if not isinstance(message["subscriber_port"], int):
            raise ValueError("REPLICA_SUBSCRIPTION.subscriber_port must be an integer")

    if message_type == BROKER_FAILED:
        if not isinstance(message["failed_broker_id"], str):
            raise ValueError("BROKER_FAILED.failed_broker_id must be a string")

    return message


def encode_message(message):
    validated_message = validate_message(message)
    return (json.dumps(validated_message, separators=(",", ":")) + "\n").encode("utf-8")


def decode_message(payload):
    if isinstance(payload, bytes):
        payload = payload.decode("utf-8")

    message = json.loads(payload.strip())
    return validate_message(message)


def _to_field_value(value):
    fv = FieldValue()
    if isinstance(value, (int, float)):
        fv.double_value = float(value)
    else:
        fv.string_value = str(value)
    return fv


def _from_field_value(fv):
    if fv.HasField("double_value"):
        return fv.double_value
    return fv.string_value


def encode_publication_protobuf(message):
    validated = validate_message(message)
    pub_fields = {}
    for key, value in validated["publication"].items():
        pub_fields[key] = _to_field_value(value)

    proto_msg = PublicationMessage(
        publication_id=validated["publication_id"],
        created_at=validated["created_at"],
        publication=Publication(fields=pub_fields),
        visited_brokers=validated["visited_brokers"],
        publisher_id=validated.get("publisher_id", ""),
    )
    payload = proto_msg.SerializeToString()
    return PROTOBUF_MAGIC + struct.pack(">I", len(payload)) + payload


def decode_publication_protobuf(payload):
    proto_msg = PublicationMessage()
    proto_msg.ParseFromString(payload)

    publication = {}
    for key, fv in proto_msg.publication.fields.items():
        publication[key] = _from_field_value(fv)

    message = {
        "type": PUBLICATION,
        "publication_id": proto_msg.publication_id,
        "created_at": proto_msg.created_at,
        "publication": publication,
        "visited_brokers": list(proto_msg.visited_brokers),
    }
    if proto_msg.publisher_id:
        message["publisher_id"] = proto_msg.publisher_id
    return validate_message(message)


async def send_message(writer, message):
    writer.write(encode_message(message))
    await writer.drain()


async def send_message_protobuf(writer, message):
    writer.write(encode_publication_protobuf(message))
    await writer.drain()


async def close_writer(writer):
    writer.close()
    try:
        await asyncio.wait_for(writer.wait_closed(), timeout=0.5)
    except (ConnectionError, OSError, RuntimeError, asyncio.TimeoutError):
        transport = getattr(writer, "transport", None)
        if transport is not None:
            transport.abort()
        pass


async def read_message(reader):
    first_byte = await reader.read(1)
    if not first_byte:
        return None

    if first_byte == PROTOBUF_MAGIC:
        length_bytes = await reader.readexactly(4)
        length = struct.unpack(">I", length_bytes)[0]
        payload = await reader.readexactly(length)
        return decode_publication_protobuf(payload)

    rest_of_line = await reader.readline()
    if not rest_of_line:
        return None
    full_line = first_byte + rest_of_line
    return decode_message(full_line)
