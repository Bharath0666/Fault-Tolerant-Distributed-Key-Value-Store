"""
StorageNode — a multi-threaded TCP server that stores key-value pairs.

Each node in the cluster runs one instance of this server.  The node
receives replication commands (PUT_REPLICA, GET_REPLICA, DELETE_REPLICA)
from the Coordinator and responds with the stored data.

Data is kept in-memory with periodic snapshots to disk for durability.
"""

import argparse
import json
import logging
import os
import socket
import threading
import time
import sys

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from config import (
    BUFFER_SIZE, SNAPSHOT_DIR, SNAPSHOT_INTERVAL, SOCKET_TIMEOUT
)
from protocol import (
    MSG_PUT_REPLICA, MSG_GET_REPLICA, MSG_DELETE_REPLICA,
    MSG_HEARTBEAT, MSG_HEARTBEAT_ACK, MSG_RESPONSE,
    build_message, send_message, recv_message,
)
from vector_clock import VectorClock, Ordering

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
)


class StorageNode:
    """
    A single node in the distributed KV store.

    Attributes
    ----------
    node_id : str
        Unique identifier (e.g. "node1").
    host, port : str, int
        Address this node listens on.
    store : dict
        In-memory store: key → {"value": ..., "vclock": dict, "deleted": bool}
    """

    def __init__(self, node_id: str, host: str, port: int):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.store: dict[str, dict] = {}
        self._lock = threading.Lock()
        self._running = False
        self._server_socket: socket.socket | None = None
        self.logger = logging.getLogger(f"StorageNode-{node_id}")

    # ── persistence ───────────────────────────────────────

    def _snapshot_path(self) -> str:
        os.makedirs(SNAPSHOT_DIR, exist_ok=True)
        return os.path.join(SNAPSHOT_DIR, f"{self.node_id}.json")

    def _save_snapshot(self) -> None:
        path = self._snapshot_path()
        with self._lock:
            data = json.dumps(self.store, indent=2)
        try:
            tmp = path + ".tmp"
            with open(tmp, "w") as f:
                f.write(data)
            # os.replace is atomic on most OS; on Windows it can fail
            # if the target is locked by another thread.
            try:
                os.replace(tmp, path)
            except (PermissionError, OSError):
                # Fallback: write directly to the target file
                with open(path, "w") as f:
                    f.write(data)
                try:
                    os.remove(tmp)
                except OSError:
                    pass
        except Exception as e:
            self.logger.debug("Snapshot save failed: %s", e)
            return
        self.logger.debug("Snapshot saved → %s", path)

    def _load_snapshot(self) -> None:
        path = self._snapshot_path()
        if os.path.exists(path):
            with open(path) as f:
                self.store = json.load(f)
            self.logger.info("Loaded snapshot from %s (%d keys)", path, len(self.store))

    def _snapshot_loop(self) -> None:
        while self._running:
            time.sleep(SNAPSHOT_INTERVAL)
            if self._running:
                self._save_snapshot()

    # ── request handlers ──────────────────────────────────

    def _handle_put(self, msg: dict) -> dict:
        key = msg["key"]
        value = msg["value"]
        incoming_vc = VectorClock.from_dict(msg.get("vclock", {}))

        with self._lock:
            if key in self.store:
                existing_vc = VectorClock.from_dict(self.store[key]["vclock"])
                ordering = existing_vc.compare(incoming_vc)

                if ordering == Ordering.AFTER:
                    # Existing is newer — reject
                    return build_message(MSG_RESPONSE, success=False,
                                         reason="stale_write",
                                         vclock=existing_vc.to_dict())
                elif ordering == Ordering.CONCURRENT:
                    # Conflict — LWW tiebreaker
                    if incoming_vc.timestamp >= existing_vc.timestamp:
                        merged = incoming_vc.merge(existing_vc)
                    else:
                        return build_message(MSG_RESPONSE, success=False,
                                             reason="concurrent_conflict_lww",
                                             vclock=existing_vc.to_dict())
                else:
                    merged = incoming_vc
            else:
                merged = incoming_vc

            self.store[key] = {
                "value": value,
                "vclock": merged.to_dict(),
                "deleted": False,
            }

        self.logger.info("PUT %s = %s", key, value)
        return build_message(MSG_RESPONSE, success=True,
                             vclock=merged.to_dict())

    def _handle_get(self, msg: dict) -> dict:
        key = msg["key"]
        with self._lock:
            entry = self.store.get(key)
        if entry is None or entry.get("deleted"):
            return build_message(MSG_RESPONSE, success=False,
                                 reason="not_found")
        return build_message(MSG_RESPONSE, success=True,
                             key=key,
                             value=entry["value"],
                             vclock=entry["vclock"])

    def _handle_delete(self, msg: dict) -> dict:
        key = msg["key"]
        incoming_vc = VectorClock.from_dict(msg.get("vclock", {}))

        with self._lock:
            if key in self.store and not self.store[key].get("deleted"):
                self.store[key]["deleted"] = True
                self.store[key]["vclock"] = incoming_vc.to_dict()
                self.logger.info("DELETE %s", key)
                return build_message(MSG_RESPONSE, success=True)
            return build_message(MSG_RESPONSE, success=False,
                                 reason="not_found")

    # ── client connection loop ────────────────────────────

    def _handle_client(self, conn: socket.socket, addr: tuple) -> None:
        """Handle a single TCP connection (runs in its own thread)."""
        try:
            conn.settimeout(SOCKET_TIMEOUT)
            msg = recv_message(conn)
            if msg is None:
                return

            msg_type = msg.get("type")

            if msg_type == MSG_HEARTBEAT:
                resp = build_message(MSG_HEARTBEAT_ACK, node_id=self.node_id)
            elif msg_type == MSG_PUT_REPLICA:
                resp = self._handle_put(msg)
            elif msg_type == MSG_GET_REPLICA:
                resp = self._handle_get(msg)
            elif msg_type == MSG_DELETE_REPLICA:
                resp = self._handle_delete(msg)
            else:
                resp = build_message(MSG_RESPONSE, success=False,
                                     reason=f"unknown_msg_type:{msg_type}")

            send_message(conn, resp)
        except (ConnectionResetError, BrokenPipeError, socket.timeout, OSError) as e:
            self.logger.debug("Connection error from %s: %s", addr, e)
        finally:
            conn.close()

    # ── server lifecycle ──────────────────────────────────

    def start(self) -> None:
        """Start accepting connections and the snapshot background thread."""
        self._load_snapshot()
        self._running = True

        self._server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_socket.bind((self.host, self.port))
        self._server_socket.listen(64)
        self._server_socket.settimeout(1.0)  # so we can check _running

        # Snapshot thread
        snap_thread = threading.Thread(target=self._snapshot_loop, daemon=True)
        snap_thread.start()

        self.logger.info("StorageNode %s listening on %s:%d", self.node_id,
                         self.host, self.port)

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
            self.logger.info("Shutting down…")
        finally:
            self.stop()

    def stop(self) -> None:
        self._running = False
        if self._server_socket:
            self._server_socket.close()
        self._save_snapshot()
        self.logger.info("Node %s stopped.", self.node_id)


# ── CLI entry point ───────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="Storage Node for Distributed KV Store")
    parser.add_argument("--node-id", required=True, help="Unique node identifier")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host")
    parser.add_argument("--port", type=int, required=True, help="Bind port")
    args = parser.parse_args()

    node = StorageNode(args.node_id, args.host, args.port)
    node.start()


if __name__ == "__main__":
    main()
