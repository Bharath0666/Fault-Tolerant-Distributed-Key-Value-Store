"""
Unit tests for the ConsistentHashRing.

Verifies:
 - Even key distribution across nodes
 - Minimal remapping when nodes join / leave
 - Preference list returns N distinct physical nodes
"""

import os
import sys
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from consistent_hash import ConsistentHashRing


class TestConsistentHashRing:

    def _make_ring(self, n_nodes=3, vnodes=150):
        ring = ConsistentHashRing(num_vnodes=vnodes)
        for i in range(1, n_nodes + 1):
            ring.add_node(f"node{i}")
        return ring

    # ── basic operations ──────────────────────────────────

    def test_add_and_contains(self):
        ring = self._make_ring(3)
        assert "node1" in ring
        assert "node2" in ring
        assert "node3" in ring
        assert len(ring) == 3

    def test_remove_node(self):
        ring = self._make_ring(3)
        ring.remove_node("node2")
        assert "node2" not in ring
        assert len(ring) == 2

    def test_get_node_returns_string(self):
        ring = self._make_ring(3)
        node = ring.get_node("hello")
        assert isinstance(node, str)
        assert node in {"node1", "node2", "node3"}

    def test_empty_ring(self):
        ring = ConsistentHashRing()
        assert ring.get_node("key") is None
        assert ring.get_preference_list("key", 3) == []

    def test_duplicate_add(self):
        ring = self._make_ring(3)
        ring.add_node("node1")  # no-op
        assert len(ring) == 3

    # ── distribution ──────────────────────────────────────

    def test_even_distribution(self):
        """
        With 150 vnodes per node, distribution across 3 nodes should be
        roughly even (each getting 25%-40% of 10 000 keys).
        """
        ring = self._make_ring(3, vnodes=150)
        counts = {"node1": 0, "node2": 0, "node3": 0}
        num_keys = 10_000
        for i in range(num_keys):
            node = ring.get_node(f"key-{i}")
            counts[node] += 1

        for node, count in counts.items():
            pct = count / num_keys
            assert 0.20 < pct < 0.45, (
                f"{node} got {pct:.1%} of keys — distribution is too skewed"
            )

    # ── minimal remapping ─────────────────────────────────

    def test_minimal_remapping_on_add(self):
        """
        Adding a 4th node should remap ≤ 35% of keys (ideally ~25%).
        Naive modulo hashing would remap ~75%.
        """
        ring = self._make_ring(3)
        num_keys = 10_000
        before = {f"key-{i}": ring.get_node(f"key-{i}") for i in range(num_keys)}

        ring.add_node("node4")
        moved = sum(
            1 for k in before if ring.get_node(k) != before[k]
        )
        pct = moved / num_keys
        assert pct < 0.35, f"{pct:.1%} of keys remapped — too many"

    def test_minimal_remapping_on_remove(self):
        ring = self._make_ring(4)
        num_keys = 10_000
        before = {f"key-{i}": ring.get_node(f"key-{i}") for i in range(num_keys)}

        ring.remove_node("node2")
        moved = sum(
            1 for k in before if ring.get_node(k) != before[k]
        )
        pct = moved / num_keys
        assert pct < 0.35, f"{pct:.1%} of keys remapped — too many"

    # ── preference list ───────────────────────────────────

    def test_preference_list_distinct(self):
        ring = self._make_ring(5)
        for i in range(100):
            plist = ring.get_preference_list(f"key-{i}", 3)
            assert len(plist) == 3
            assert len(set(plist)) == 3, "preference list has duplicates"

    def test_preference_list_capped(self):
        """If N > number of physical nodes, list is capped."""
        ring = self._make_ring(2)
        plist = ring.get_preference_list("key", 5)
        assert len(plist) == 2

    def test_preference_list_first_is_primary(self):
        ring = self._make_ring(3)
        for i in range(100):
            key = f"key-{i}"
            primary = ring.get_node(key)
            plist = ring.get_preference_list(key, 3)
            assert plist[0] == primary


class TestHashDeterminism:
    """Keys should always map to the same node (given the same ring)."""

    def test_deterministic(self):
        ring = ConsistentHashRing(num_vnodes=150)
        for i in range(1, 4):
            ring.add_node(f"node{i}")

        results = [ring.get_node("stable-key") for _ in range(1000)]
        assert len(set(results)) == 1
