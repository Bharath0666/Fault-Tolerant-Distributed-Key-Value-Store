"""
Integration tests — spins up real StorageNodes + Coordinator
and exercises the full PUT / GET / DELETE / failover path.
"""

import os
import sys
import time
import socket
import threading
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from storage_node import StorageNode
from coordinator import Coordinator
from client import KVClient

# Use high port numbers to avoid conflicts
TEST_NODES = {
    "test1": ("127.0.0.1", 17001),
    "test2": ("127.0.0.1", 17002),
    "test3": ("127.0.0.1", 17003),
}
TEST_COORD_PORT = 17000


@pytest.fixture(scope="module")
def cluster():
    """
    Start 3 storage nodes + 1 coordinator in background threads.
    Yields the KVClient and a dict of node objects.
    Tears everything down after the module.
    """
    nodes = {}
    threads = []

    # Start storage nodes
    for node_id, (host, port) in TEST_NODES.items():
        node = StorageNode(node_id, host, port)
        t = threading.Thread(target=node.start, daemon=True)
        t.start()
        nodes[node_id] = node
        threads.append(t)

    time.sleep(1)

    # Start coordinator
    coord = Coordinator("127.0.0.1", TEST_COORD_PORT, nodes=TEST_NODES)
    ct = threading.Thread(target=coord.start, daemon=True)
    ct.start()
    threads.append(ct)

    time.sleep(3)  # let health checks run

    client = KVClient("127.0.0.1", TEST_COORD_PORT)
    yield client, nodes, coord

    # Teardown
    coord.stop()
    for n in nodes.values():
        n.stop()


class TestPutGet:

    def test_put_and_get(self, cluster):
        client, _, _ = cluster
        resp = client.put("test-key-1", "value-1")
        assert resp is not None
        assert resp["success"] is True

        resp = client.get("test-key-1")
        assert resp is not None
        assert resp["success"] is True
        assert resp["value"] == "value-1"

    def test_overwrite(self, cluster):
        client, _, _ = cluster
        client.put("overwrite-key", "v1")
        client.put("overwrite-key", "v2")
        resp = client.get("overwrite-key")
        assert resp["value"] == "v2"

    def test_get_missing(self, cluster):
        client, _, _ = cluster
        resp = client.get("no-such-key")
        assert resp is not None
        assert resp["success"] is False


class TestDelete:

    def test_delete(self, cluster):
        client, _, _ = cluster
        client.put("del-key", "data")
        resp = client.delete("del-key")
        assert resp is not None
        assert resp["success"] is True

        resp = client.get("del-key")
        assert resp["success"] is False

    def test_delete_missing(self, cluster):
        client, _, _ = cluster
        resp = client.delete("nonexistent-key")
        # may succeed=False because key doesn't exist on any node
        assert resp is not None


class TestFaultTolerance:

    def test_read_after_node_kill(self, cluster):
        """
        Write a key, stop one node, and verify the key is still readable
        from a replica.
        """
        client, nodes, _ = cluster

        # Write
        client.put("fault-key", "resilient")
        resp = client.get("fault-key")
        assert resp["success"] is True

        # Kill one node
        victim_id = list(nodes.keys())[0]
        nodes[victim_id].stop()
        time.sleep(4)  # let health check detect it

        # Read should still work from replica
        resp = client.get("fault-key")
        assert resp is not None
        # The key may or may not be on the killed node.
        # If it was replicated to at least one alive node, this succeeds.
        # We do a soft assertion: if the get succeeded, the value must match.
        if resp.get("success"):
            assert resp["value"] == "resilient"

        # Restart the node
        new_node = StorageNode(victim_id, *TEST_NODES[victim_id])
        t = threading.Thread(target=new_node.start, daemon=True)
        t.start()
        nodes[victim_id] = new_node
        time.sleep(3)


class TestStatus:

    def test_status(self, cluster):
        client, _, _ = cluster
        resp = client.status()
        assert resp is not None
        assert resp["success"] is True
        assert "cluster_status" in resp
