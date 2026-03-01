"""
Vector Clock implementation for conflict detection / resolution.

Each value stored in the KV-store carries a VectorClock.  When two
versions are *concurrent* (neither happened-before the other), the
system uses a last-writer-wins (LWW) wall-clock tiebreaker.
"""

from __future__ import annotations

import time
from enum import Enum
from typing import Dict


class Ordering(Enum):
    EQUAL      = "EQUAL"
    BEFORE     = "BEFORE"      # self happened-before other
    AFTER      = "AFTER"       # self happened-after  other
    CONCURRENT = "CONCURRENT"  # neither dominates


class VectorClock:
    """
    A vector clock tracks causality across distributed nodes.

    Internally it is a ``dict[node_id → counter]``.
    """

    def __init__(self, clock: Dict[str, int] | None = None,
                 timestamp: float | None = None):
        self.clock: Dict[str, int] = dict(clock) if clock else {}
        self.timestamp: float = timestamp if timestamp is not None else time.time()

    # ── mutations ─────────────────────────────────────────

    def increment(self, node_id: str) -> "VectorClock":
        """Increment the counter for *node_id* and update the wall-clock."""
        self.clock[node_id] = self.clock.get(node_id, 0) + 1
        self.timestamp = time.time()
        return self

    def merge(self, other: "VectorClock") -> "VectorClock":
        """
        Merge with *other* by taking element-wise max.
        Returns a NEW VectorClock (does not mutate self).
        """
        merged: Dict[str, int] = dict(self.clock)
        for node_id, cnt in other.clock.items():
            merged[node_id] = max(merged.get(node_id, 0), cnt)
        return VectorClock(merged, max(self.timestamp, other.timestamp))

    # ── comparison ────────────────────────────────────────

    def compare(self, other: "VectorClock") -> Ordering:
        """
        Compare this clock with *other*.

        Returns
        -------
        Ordering.EQUAL      – identical clocks
        Ordering.BEFORE     – self happened-before other
        Ordering.AFTER      – self happened-after  other
        Ordering.CONCURRENT – neither dominates (conflict)
        """
        all_keys = set(self.clock) | set(other.clock)
        if not all_keys:
            return Ordering.EQUAL

        self_le = True   # every self[k] <= other[k]
        other_le = True  # every other[k] <= self[k]

        for k in all_keys:
            s = self.clock.get(k, 0)
            o = other.clock.get(k, 0)
            if s > o:
                self_le = False
            if s < o:
                other_le = False

        if self_le and other_le:
            return Ordering.EQUAL
        if self_le:
            return Ordering.BEFORE
        if other_le:
            return Ordering.AFTER
        return Ordering.CONCURRENT

    # ── serialization ─────────────────────────────────────

    def to_dict(self) -> dict:
        """Serialize to a plain dict suitable for JSON."""
        return {"clock": self.clock, "timestamp": self.timestamp}

    @classmethod
    def from_dict(cls, data: dict) -> "VectorClock":
        """Deserialize from a plain dict."""
        return cls(clock=data.get("clock", {}),
                   timestamp=data.get("timestamp", time.time()))

    # ── dunder ────────────────────────────────────────────

    def __repr__(self) -> str:
        return f"VectorClock({self.clock}, ts={self.timestamp:.3f})"

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, VectorClock):
            return NotImplemented
        return self.clock == other.clock
