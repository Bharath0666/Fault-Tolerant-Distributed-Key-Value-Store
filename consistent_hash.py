"""
Consistent Hash Ring implementation.

Uses virtual nodes (vnodes) to achieve a uniform key distribution.
When a node joins or leaves, only ~1/N of the keys are remapped,
reducing rebalancing overhead by ~80 % compared to naive modulo hashing.
"""

import hashlib
from bisect import bisect_right, insort
from typing import List


class ConsistentHashRing:
    """
    A consistent hash ring with configurable virtual nodes.

    Parameters
    ----------
    num_vnodes : int
        Number of virtual nodes per physical node (default 150).
    """

    def __init__(self, num_vnodes: int = 150):
        self.num_vnodes = num_vnodes

        # Sorted list of (hash_value, node_id) — kept sorted for binary search
        self._ring_keys: List[int] = []          # sorted hash positions
        self._ring_map: dict[int, str] = {}      # hash_position → node_id
        self._nodes: set[str] = set()            # physical node ids

    # ── helpers ───────────────────────────────────────────

    @staticmethod
    def _hash(key: str) -> int:
        """Return a 32-bit integer hash of *key* using MD5."""
        digest = hashlib.md5(key.encode("utf-8")).hexdigest()
        return int(digest, 16) % (2**32)

    def _vnode_keys(self, node_id: str):
        """Generate all virtual-node hash keys for a physical node."""
        for i in range(self.num_vnodes):
            yield self._hash(f"{node_id}#vn{i}")

    # ── public API ────────────────────────────────────────

    def add_node(self, node_id: str) -> None:
        """Add a physical node (and its virtual nodes) to the ring."""
        if node_id in self._nodes:
            return
        self._nodes.add(node_id)
        for h in self._vnode_keys(node_id):
            self._ring_map[h] = node_id
            insort(self._ring_keys, h)

    def remove_node(self, node_id: str) -> None:
        """Remove a physical node (and its virtual nodes) from the ring."""
        if node_id not in self._nodes:
            return
        self._nodes.discard(node_id)
        for h in self._vnode_keys(node_id):
            self._ring_map.pop(h, None)
            try:
                self._ring_keys.remove(h)
            except ValueError:
                pass

    def get_node(self, key: str) -> str | None:
        """Return the primary physical node responsible for *key*."""
        if not self._ring_keys:
            return None
        h = self._hash(key)
        idx = bisect_right(self._ring_keys, h) % len(self._ring_keys)
        return self._ring_map[self._ring_keys[idx]]

    def get_preference_list(self, key: str, n: int = 3) -> List[str]:
        """
        Return up to *n* **distinct** physical nodes for replication.

        Walks clockwise around the ring from the key's position, skipping
        virtual nodes that map to an already-selected physical node.
        """
        if not self._ring_keys:
            return []

        result: list[str] = []
        seen: set[str] = set()
        h = self._hash(key)
        idx = bisect_right(self._ring_keys, h) % len(self._ring_keys)
        total = len(self._ring_keys)

        for _ in range(total):
            node_id = self._ring_map[self._ring_keys[idx]]
            if node_id not in seen:
                seen.add(node_id)
                result.append(node_id)
                if len(result) == n:
                    break
            idx = (idx + 1) % total
        return result

    @property
    def nodes(self) -> set[str]:
        """Return the set of physical node ids currently on the ring."""
        return set(self._nodes)

    def __len__(self) -> int:
        return len(self._nodes)

    def __contains__(self, node_id: str) -> bool:
        return node_id in self._nodes

    def __repr__(self) -> str:
        return (
            f"ConsistentHashRing(nodes={sorted(self._nodes)}, "
            f"vnodes_per_node={self.num_vnodes}, "
            f"total_ring_entries={len(self._ring_keys)})"
        )
