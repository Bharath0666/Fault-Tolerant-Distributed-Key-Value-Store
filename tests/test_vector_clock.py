"""
Unit tests for VectorClock.

Verifies:
 - Increment / merge logic
 - All four ordering relations (EQUAL, BEFORE, AFTER, CONCURRENT)
 - Serialization round-trip
"""

import os
import sys
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from vector_clock import VectorClock, Ordering


class TestVectorClockIncrement:

    def test_increment_new_node(self):
        vc = VectorClock()
        vc.increment("A")
        assert vc.clock == {"A": 1}

    def test_increment_existing_node(self):
        vc = VectorClock({"A": 3})
        vc.increment("A")
        assert vc.clock == {"A": 4}

    def test_increment_returns_self(self):
        vc = VectorClock()
        result = vc.increment("A")
        assert result is vc


class TestVectorClockMerge:

    def test_merge_disjoint(self):
        a = VectorClock({"A": 1}, timestamp=1.0)
        b = VectorClock({"B": 2}, timestamp=2.0)
        merged = a.merge(b)
        assert merged.clock == {"A": 1, "B": 2}
        assert merged.timestamp == 2.0

    def test_merge_overlapping(self):
        a = VectorClock({"A": 3, "B": 1}, timestamp=1.0)
        b = VectorClock({"A": 1, "B": 5}, timestamp=2.0)
        merged = a.merge(b)
        assert merged.clock == {"A": 3, "B": 5}

    def test_merge_does_not_mutate(self):
        a = VectorClock({"A": 1})
        b = VectorClock({"A": 5})
        merged = a.merge(b)
        assert a.clock == {"A": 1}   # unchanged
        assert merged.clock == {"A": 5}


class TestVectorClockCompare:

    def test_equal(self):
        a = VectorClock({"A": 1, "B": 2})
        b = VectorClock({"A": 1, "B": 2})
        assert a.compare(b) == Ordering.EQUAL

    def test_before(self):
        a = VectorClock({"A": 1, "B": 1})
        b = VectorClock({"A": 2, "B": 1})
        assert a.compare(b) == Ordering.BEFORE

    def test_after(self):
        a = VectorClock({"A": 2, "B": 1})
        b = VectorClock({"A": 1, "B": 1})
        assert a.compare(b) == Ordering.AFTER

    def test_concurrent(self):
        a = VectorClock({"A": 2, "B": 1})
        b = VectorClock({"A": 1, "B": 2})
        assert a.compare(b) == Ordering.CONCURRENT

    def test_empty_clocks(self):
        a = VectorClock()
        b = VectorClock()
        assert a.compare(b) == Ordering.EQUAL

    def test_one_empty(self):
        a = VectorClock()
        b = VectorClock({"A": 1})
        assert a.compare(b) == Ordering.BEFORE

    def test_missing_key_treated_as_zero(self):
        a = VectorClock({"A": 1})
        b = VectorClock({"A": 1, "B": 1})
        assert a.compare(b) == Ordering.BEFORE


class TestVectorClockSerialization:

    def test_round_trip(self):
        vc = VectorClock({"X": 5, "Y": 3}, timestamp=1234.5)
        data = vc.to_dict()
        restored = VectorClock.from_dict(data)
        assert restored.clock == vc.clock
        assert restored.timestamp == vc.timestamp

    def test_from_empty_dict(self):
        vc = VectorClock.from_dict({})
        assert vc.clock == {}
