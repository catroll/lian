"""Idempotent pymongo monitoring registration for the Mongo extra."""

from __future__ import annotations

import contextlib
from typing import Any

try:
    from pymongo import monitoring
except ImportError as error:  # pragma: no cover - exercised without extras
    raise ImportError("install lian2[mongo] to use lian2.extras.mongo_monitoring") from error


class CommandLogger(monitoring.CommandListener):
    def __init__(self, logger: Any) -> None:
        self.logger = logger

    def started(self, event: Any) -> None:
        self.logger.info(f"Command {event.command_name} with request id {event.request_id} started on server {event.connection_id}")

    def succeeded(self, event: Any) -> None:
        self.logger.info(
            f"Command {event.command_name} with request id {event.request_id} on server {event.connection_id} "
            f"succeeded in {event.duration_micros} microseconds"
        )

    def failed(self, event: Any) -> None:
        self.logger.info(
            f"Command {event.command_name} with request id {event.request_id} on server {event.connection_id} "
            f"failed in {event.duration_micros} microseconds"
        )


class ServerLogger(monitoring.ServerListener):
    def __init__(self, logger: Any) -> None:
        self.logger = logger

    def opened(self, event: Any) -> None:
        self.logger.info(f"Server {event.server_address} added to topology {event.topology_id}")

    def description_changed(self, event: Any) -> None:
        previous_server_type = event.previous_description.server_type
        new_server_type = event.new_description.server_type
        if new_server_type != previous_server_type:
            self.logger.info(
                f"Server {event.server_address} changed type from {event.previous_description.server_type_name} " f"to {event.new_description.server_type_name}"
            )

    def closed(self, event: Any) -> None:
        self.logger.warning(f"Server {event.server_address} removed from topology {event.topology_id}")


class HeartbeatLogger(monitoring.ServerHeartbeatListener):
    def __init__(self, logger: Any) -> None:
        self.logger = logger

    def started(self, event: Any) -> None:
        self.logger.info(f"Heartbeat sent to server {event.connection_id}")

    def succeeded(self, event: Any) -> None:
        self.logger.info(f"Heartbeat to server {event.connection_id} succeeded with reply {event.reply.document}")

    def failed(self, event: Any) -> None:
        self.logger.warning(f"Heartbeat to server {event.connection_id} failed with error {event.reply}")


class TopologyLogger(monitoring.TopologyListener):
    def __init__(self, logger: Any) -> None:
        self.logger = logger

    def opened(self, event: Any) -> None:
        self.logger.info(f"Topology with id {event.topology_id} opened")

    def description_changed(self, event: Any) -> None:
        self.logger.info(f"Topology description updated for topology id {event.topology_id}")
        previous_topology_type = event.previous_description.topology_type
        new_topology_type = event.new_description.topology_type
        if new_topology_type != previous_topology_type:
            self.logger.info(
                f"Topology {event.topology_id} changed type from {event.previous_description.topology_type_name} "
                f"to {event.new_description.topology_type_name}"
            )

    def closed(self, event: Any) -> None:
        self.logger.info(f"Topology with id {event.topology_id} closed")


_REGISTERED: dict[type[Any], Any] = {}
_LISTENER_LISTS = {
    CommandLogger: "command_listeners",
    ServerLogger: "server_listeners",
    HeartbeatLogger: "server_heartbeat_listeners",
    TopologyLogger: "topology_listeners",
}


def register(logger: Any) -> None:
    listeners = [CommandLogger(logger), ServerLogger(logger), HeartbeatLogger(logger), TopologyLogger(logger)]
    for listener in listeners:
        key = type(listener)
        if key in _REGISTERED:
            continue
        monitoring.register(listener)
        _REGISTERED[key] = listener


def unregister() -> None:
    listeners = list(_REGISTERED.values())
    _REGISTERED.clear()
    for listener in listeners:
        attr = _LISTENER_LISTS.get(type(listener))
        container = getattr(getattr(monitoring, "_LISTENERS", None), attr, None) if attr else None
        if container is not None:
            with contextlib.suppress(ValueError):
                container.remove(listener)
