"""
KVClient — interactive TCP client for the Distributed Key-Value Store.

Connects to the Coordinator and provides a REPL interface for
GET, PUT, DELETE, and STATUS commands.
"""

import argparse
import os
import socket
import sys

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from config import COORDINATOR_HOST, COORDINATOR_PORT, SOCKET_TIMEOUT
from protocol import (
    MSG_PUT, MSG_GET, MSG_DELETE, MSG_STATUS,
    build_message, send_message, recv_message,
)

BANNER = r"""
╔══════════════════════════════════════════════════════════════╗
║      Fault-Tolerant Distributed Key-Value Store Client      ║
╠══════════════════════════════════════════════════════════════╣
║  Commands:                                                   ║
║    PUT <key> <value>   — store a key-value pair              ║
║    GET <key>           — retrieve a value                    ║
║    DELETE <key>        — remove a key                        ║
║    STATUS              — show cluster health                 ║
║    HELP                — show this help                      ║
║    EXIT / QUIT         — disconnect                          ║
╚══════════════════════════════════════════════════════════════╝
"""


class KVClient:
    """Client that talks to the Coordinator over TCP."""

    def __init__(self, host: str, port: int):
        self.host = host
        self.port = port

    def _send(self, msg: dict) -> dict | None:
        """Open a fresh TCP connection, send *msg*, return the response."""
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(SOCKET_TIMEOUT)
                s.connect((self.host, self.port))
                send_message(s, msg)
                return recv_message(s)
        except (ConnectionRefusedError, socket.timeout, OSError) as e:
            print(f"  ✗ Connection error: {e}")
            return None

    # ── public API ────────────────────────────────────────

    def put(self, key: str, value: str) -> dict | None:
        msg = build_message(MSG_PUT, key=key, value=value)
        return self._send(msg)

    def get(self, key: str) -> dict | None:
        msg = build_message(MSG_GET, key=key)
        return self._send(msg)

    def delete(self, key: str) -> dict | None:
        msg = build_message(MSG_DELETE, key=key)
        return self._send(msg)

    def status(self) -> dict | None:
        msg = build_message(MSG_STATUS)
        return self._send(msg)


# ── pretty-print helpers ─────────────────────────────────

def _print_response(resp: dict | None) -> None:
    if resp is None:
        print("  ✗ No response from coordinator.")
        return

    success = resp.get("success", False)
    if success:
        value = resp.get("value")
        if value is not None:
            print(f"  ✓ Value: {value}")
            vc = resp.get("vclock", {})
            served = resp.get("served_by", "?")
            print(f"    (served_by={served}, vclock={vc.get('clock', {})})")
        elif resp.get("cluster_status"):
            print("  ✓ Cluster Status:")
            for node, alive in resp["cluster_status"].items():
                icon = "🟢" if alive else "🔴"
                print(f"    {icon} {node}: {'alive' if alive else 'dead'}")
        else:
            acks = resp.get("acks", "?")
            replicas = resp.get("replicas", [])
            print(f"  ✓ OK (acks={acks}, replicas={replicas})")
    else:
        reason = resp.get("reason", "unknown")
        print(f"  ✗ Failed: {reason}")


# ── REPL ──────────────────────────────────────────────────

def repl(client: KVClient) -> None:
    print(BANNER)
    print(f"  Connected to coordinator at {client.host}:{client.port}\n")

    while True:
        try:
            raw = input("kv> ").strip()
        except (EOFError, KeyboardInterrupt):
            print("\nBye!")
            break

        if not raw:
            continue

        parts = raw.split(maxsplit=2)
        cmd = parts[0].upper()

        if cmd in ("EXIT", "QUIT"):
            print("Bye!")
            break

        elif cmd == "HELP":
            print(BANNER)

        elif cmd == "PUT":
            if len(parts) < 3:
                print("  Usage: PUT <key> <value>")
                continue
            resp = client.put(parts[1], parts[2])
            _print_response(resp)

        elif cmd == "GET":
            if len(parts) < 2:
                print("  Usage: GET <key>")
                continue
            resp = client.get(parts[1])
            _print_response(resp)

        elif cmd == "DELETE":
            if len(parts) < 2:
                print("  Usage: DELETE <key>")
                continue
            resp = client.delete(parts[1])
            _print_response(resp)

        elif cmd == "STATUS":
            resp = client.status()
            _print_response(resp)

        else:
            print(f"  Unknown command: {cmd}. Type HELP for usage.")


# ── CLI ───────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="KV Store Client")
    parser.add_argument("--host", default=COORDINATOR_HOST, help="Coordinator host")
    parser.add_argument("--port", type=int, default=COORDINATOR_PORT,
                        help="Coordinator port")
    args = parser.parse_args()

    client = KVClient(args.host, args.port)
    repl(client)


if __name__ == "__main__":
    main()
