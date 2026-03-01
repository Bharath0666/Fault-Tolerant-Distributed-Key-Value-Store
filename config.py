"""
Cluster configuration for the Distributed Key-Value Store.
"""

# ──────────────────────────────────────────────
# Node definitions  (id → (host, port))
# ──────────────────────────────────────────────
NODES = {
    "node1": ("127.0.0.1", 5001),
    "node2": ("127.0.0.1", 5002),
    "node3": ("127.0.0.1", 5003),
}

# ──────────────────────────────────────────────
# Coordinator
# ──────────────────────────────────────────────
COORDINATOR_HOST = "127.0.0.1"
COORDINATOR_PORT = 6000

# ──────────────────────────────────────────────
# Replication & consistency
# ──────────────────────────────────────────────
REPLICATION_FACTOR = 3          # N  — total copies of each key
WRITE_QUORUM      = 2           # W  — acks required before responding to client
READ_QUORUM       = 1           # R  — successful reads needed (fast reads)

# ──────────────────────────────────────────────
# Consistent hash ring
# ──────────────────────────────────────────────
VIRTUAL_NODES = 150             # virtual nodes per physical node

# ──────────────────────────────────────────────
# Health checking
# ──────────────────────────────────────────────
HEARTBEAT_INTERVAL = 2.0        # seconds between heartbeat pings
HEARTBEAT_TIMEOUT  = 5.0        # seconds before a node is declared dead

# ──────────────────────────────────────────────
# Networking
# ──────────────────────────────────────────────
SOCKET_TIMEOUT     = 3.0        # seconds for individual socket operations
BUFFER_SIZE        = 65536      # bytes per recv call

# ──────────────────────────────────────────────
# Persistence
# ──────────────────────────────────────────────
SNAPSHOT_DIR       = "snapshots"
SNAPSHOT_INTERVAL  = 30.0       # seconds between disk snapshots
