"""
Coordinator — the routing and replication layer.

The coordinator is the single entry-point for all client requests.
It hashes the key using the consistent hash ring, determines the
preference list (N replicas), and forwards the operation to the
appropriate StorageNodes.

It also runs a background health-monitor that pings every node
and marks unreachable nodes as dead so they are skipped during routing.
"""

import argparse
import logging
import os
import socket
import sys
import threading
import time
from typing import Dict, List, Optional, Tuple

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from config import (
    NODES, REPLICATION_FACTOR, WRITE_QUORUM, READ_QUORUM,
    HEARTBEAT_INTERVAL, HEARTBEAT_TIMEOUT, SOCKET_TIMEOUT,
    VIRTUAL_NODES, COORDINATOR_HOST, COORDINATOR_PORT,
)
from protocol import (
    MSG_PUT, MSG_GET, MSG_DELETE, MSG_STATUS,
    MSG_PUT_REPLICA, MSG_GET_REPLICA, MSG_DELETE_REPLICA,
    MSG_HEARTBEAT, MSG_HEARTBEAT_ACK, MSG_RESPONSE,
    build_message, send_message, recv_message,
)
from consistent_hash import ConsistentHashRing
from vector_clock import VectorClock, Ordering

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [Coordinator] %(levelname)s: %(message)s",
)
logger = logging.getLogger("Coordinator")


class Coordinator:
    """
    Routes client requests to the correct StorageNodes and manages
    replication, quorum writes, and failover reads.
    """

    def __init__(self, host: str, port: int,
                 nodes: Dict[str, Tuple[str, int]] | None = None):
        self.host = host
        self.port = port
        self.nodes: Dict[str, Tuple[str, int]] = nodes or dict(NODES)

        # Build the hash ring
        self.ring = ConsistentHashRing(num_vnodes=VIRTUAL_NODES)
        for node_id in self.nodes:
            self.ring.add_node(node_id)

        # Health state
        self._node_status: Dict[str, bool] = {nid: True for nid in self.nodes}
        self._status_lock = threading.Lock()

        self._running = False
        self._server_socket: socket.socket | None = None

    # ── low-level node communication ─────────────────────

    def _send_to_node(self, node_id: str, msg: dict,
                      timeout: float = SOCKET_TIMEOUT) -> dict | None:
        """Open a TCP connection to *node_id*, send *msg*, return response."""
        if node_id not in self.nodes:
            return None
        host, port = self.nodes[node_id]
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(timeout)
                s.connect((host, port))
                send_message(s, msg)
                return recv_message(s)
        except (ConnectionRefusedError, socket.timeout, OSError) as e:
            logger.debug("Cannot reach %s: %s", node_id, e)
            return None

    # ── health monitor ────────────────────────────────────

    def _health_check_loop(self) -> None:
        """Periodically ping every node and update its status."""
        while self._running:
            for node_id in list(self.nodes):
                ping = build_message(MSG_HEARTBEAT)
                resp = self._send_to_node(node_id, ping, timeout=HEARTBEAT_TIMEOUT)
                alive = resp is not None and resp.get("type") == MSG_HEARTBEAT_ACK
                with self._status_lock:
                    prev = self._node_status.get(node_id, True)
                    self._node_status[node_id] = alive
                    if prev and not alive:
                        logger.warning("⚠ Node %s is DOWN", node_id)
                    elif not prev and alive:
                        logger.info("✓ Node %s is back UP", node_id)
            time.sleep(HEARTBEAT_INTERVAL)

    def _is_alive(self, node_id: str) -> bool:
        with self._status_lock:
            return self._node_status.get(node_id, False)

    # ── PUT ───────────────────────────────────────────────

    def _handle_put(self, msg: dict) -> dict:
        key = msg["key"]
        value = msg["value"]

        # Build vector clock — increment for this write
        incoming = msg.get("vclock")
        vc = VectorClock.from_dict(incoming) if incoming else VectorClock()
        vc.increment("coordinator")

        pref_list = self.ring.get_preference_list(key, REPLICATION_FACTOR)

        # Send to all replicas, collect acks
        replica_msg = build_message(MSG_PUT_REPLICA,
                                    key=key, value=value,
                                    vclock=vc.to_dict())
        acks = 0
        errors = []
        for node_id in pref_list:
            if not self._is_alive(node_id):
                errors.append(f"{node_id}:dead")
                continue
            resp = self._send_to_node(node_id, replica_msg)
            if resp and resp.get("success"):
                acks += 1
            else:
                reason = resp.get("reason", "no_response") if resp else "unreachable"
                errors.append(f"{node_id}:{reason}")

        if acks >= WRITE_QUORUM:
            return build_message(MSG_RESPONSE, success=True,
                                 key=key, acks=acks,
                                 vclock=vc.to_dict(),
                                 replicas=pref_list)
        else:
            return build_message(MSG_RESPONSE, success=False,
                                 reason="write_quorum_not_met",
                                 acks=acks, required=WRITE_QUORUM,
                                 errors=errors)

    # ── GET ───────────────────────────────────────────────

    def _handle_get(self, msg: dict) -> dict:
        key = msg["key"]
        pref_list = self.ring.get_preference_list(key, REPLICATION_FACTOR)
        get_msg = build_message(MSG_GET_REPLICA, key=key)

        # Try nodes in preference order; return first success
        for node_id in pref_list:
            if not self._is_alive(node_id):
                continue
            resp = self._send_to_node(node_id, get_msg)
            if resp and resp.get("success"):
                return build_message(MSG_RESPONSE, success=True,
                                     key=key,
                                     value=resp["value"],
                                     vclock=resp.get("vclock"),
                                     served_by=node_id)

        return build_message(MSG_RESPONSE, success=False,
                             reason="key_not_found_or_all_replicas_down",
                             key=key, tried=pref_list)

    # ── DELETE ────────────────────────────────────────────

    def _handle_delete(self, msg: dict) -> dict:
        key = msg["key"]
        vc = VectorClock()
        vc.increment("coordinator")

        pref_list = self.ring.get_preference_list(key, REPLICATION_FACTOR)
        del_msg = build_message(MSG_DELETE_REPLICA, key=key,
                                vclock=vc.to_dict())

        acks = 0
        for node_id in pref_list:
            if not self._is_alive(node_id):
                continue
            resp = self._send_to_node(node_id, del_msg)
            if resp and resp.get("success"):
                acks += 1

        if acks >= WRITE_QUORUM:
            return build_message(MSG_RESPONSE, success=True, key=key, acks=acks)
        elif acks > 0:
            return build_message(MSG_RESPONSE, success=True, key=key, acks=acks,
                                 warning="partial_delete")
        else:
            return build_message(MSG_RESPONSE, success=False,
                                 reason="key_not_found_or_all_replicas_down")

    # ── STATUS ────────────────────────────────────────────

    def _handle_status(self) -> dict:
        with self._status_lock:
            status = dict(self._node_status)
        return build_message(MSG_RESPONSE, success=True,
                             cluster_status=status,
                             ring=repr(self.ring))

    # ── client connection loop ────────────────────────────

    def _handle_client(self, conn: socket.socket, addr: tuple) -> None:
        try:
            conn.settimeout(SOCKET_TIMEOUT)
            msg = recv_message(conn)
            if msg is None:
                return

            msg_type = msg.get("type")
            if msg_type == MSG_PUT:
                resp = self._handle_put(msg)
            elif msg_type == MSG_GET:
                resp = self._handle_get(msg)
            elif msg_type == MSG_DELETE:
                resp = self._handle_delete(msg)
            elif msg_type == MSG_STATUS:
                resp = self._handle_status()
            else:
                resp = build_message(MSG_RESPONSE, success=False,
                                     reason=f"unknown_command:{msg_type}")

            send_message(conn, resp)
        except (ConnectionResetError, BrokenPipeError, socket.timeout, OSError) as e:
            logger.debug("Client connection error from %s: %s", addr, e)
        finally:
            conn.close()

    # ── server lifecycle ──────────────────────────────────

    def start(self) -> None:
        self._running = True

        # Start health checker
        hc = threading.Thread(target=self._health_check_loop, daemon=True)
        hc.start()

        self._server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_socket.bind((self.host, self.port))
        self._server_socket.listen(64)
        self._server_socket.settimeout(1.0)

        logger.info("Coordinator listening on %s:%d", self.host, self.port)
        logger.info("Cluster nodes: %s", list(self.nodes.keys()))

        try:
            while self._running:
                try:
                    conn, addr = self._server_socket.accept()
                    t = threading.Thread(target=self._handle_client,
                                         args=(conn, addr), daemon=True)
                    t.start()
                except socket.timeout:
                    continue
                except OSError:
                    if not self._running:
                        break
                    raise
        except KeyboardInterrupt:
            logger.info("Shutting down…")
        finally:
            self.stop()

    def stop(self) -> None:
        self._running = False
        if self._server_socket:
            self._server_socket.close()
        logger.info("Coordinator stopped.")


# ── CLI ───────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="Coordinator for Distributed KV Store")
    parser.add_argument("--host", default=COORDINATOR_HOST, help="Bind host")
    parser.add_argument("--port", type=int, default=COORDINATOR_PORT, help="Bind port")
    args = parser.parse_args()

    coord = Coordinator(args.host, args.port)
    coord.start()


if __name__ == "__main__":
    main()
