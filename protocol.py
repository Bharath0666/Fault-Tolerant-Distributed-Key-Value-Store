"""
TCP message protocol for the Distributed Key-Value Store.

Wire format
-----------
Every message is a length-prefixed JSON payload:

    [4-byte big-endian length][JSON payload of that length]

This allows the receiver to know exactly how many bytes to read.
"""

import json
import struct
import socket

from config import BUFFER_SIZE

# ──────────────────────────────────────────────
# Message types
# ──────────────────────────────────────────────
# Client ↔ Coordinator
MSG_PUT        = "PUT"
MSG_GET        = "GET"
MSG_DELETE     = "DELETE"
MSG_STATUS     = "STATUS"

# Coordinator ↔ StorageNode (internal replication)
MSG_PUT_REPLICA    = "PUT_REPLICA"
MSG_GET_REPLICA    = "GET_REPLICA"
MSG_DELETE_REPLICA = "DELETE_REPLICA"

# Health checking
MSG_HEARTBEAT      = "HEARTBEAT"
MSG_HEARTBEAT_ACK  = "HEARTBEAT_ACK"

# Generic response
MSG_RESPONSE   = "RESPONSE"


def build_message(msg_type: str, **kwargs) -> dict:
    """Build a message dict with the given type and payload fields."""
    return {"type": msg_type, **kwargs}


def send_message(sock: socket.socket, msg: dict) -> None:
    """Send a length-prefixed JSON message over a TCP socket."""
    payload = json.dumps(msg).encode("utf-8")
    header  = struct.pack("!I", len(payload))
    sock.sendall(header + payload)


def recv_message(sock: socket.socket) -> dict | None:
    """
    Receive a length-prefixed JSON message from a TCP socket.
    Returns None if the connection is closed.
    """
    # Read the 4-byte length header
    header = _recv_exact(sock, 4)
    if header is None:
        return None
    length = struct.unpack("!I", header)[0]

    # Read the JSON payload
    payload = _recv_exact(sock, length)
    if payload is None:
        return None
    return json.loads(payload.decode("utf-8"))


def _recv_exact(sock: socket.socket, n: int) -> bytes | None:
    """Read exactly *n* bytes from *sock*, or return None on disconnect."""
    data = b""
    while len(data) < n:
        chunk = sock.recv(min(n - len(data), BUFFER_SIZE))
        if not chunk:
            return None
        data += chunk
    return data
