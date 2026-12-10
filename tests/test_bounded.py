import unittest

from mptcp_owner_validator.bounded import BoundedQueue, BoundedRing, BoundedTable
from mptcp_owner_validator.errors import MemoryLimitError


class BoundedContainerTests(unittest.TestCase):
    def test_table_enforces_items_and_bytes(self) -> None:
        table = BoundedTable[int, str](
            max_items=2, max_bytes=20, name="test", cost=lambda value: len(value.encode())
        )
        table.put(1, "abc")
        table.put(2, "def")
        with self.assertRaises(MemoryLimitError):
            table.put(3, "ghi")

        small = BoundedTable[int, str](
            max_items=10, max_bytes=8, name="bytes", cost=lambda value: len(value.encode())
        )
        with self.assertRaises(MemoryLimitError):
            small.put(1, "abcdefghij")

    def test_table_update_adjusts_bytes(self) -> None:
        table = BoundedTable[int, str](
            max_items=4, max_bytes=30, name="update", cost=lambda value: len(value.encode())
        )
        table.put(1, "abc")
        table.put(1, "abcd")
        self.assertEqual(table.get(1), "abcd")
        self.assertGreater(table.current_bytes, 0)
        self.assertEqual(table.peak_items, 1)

    def test_queue_fifo_and_snapshot(self) -> None:
        queue = BoundedQueue[int](max_items=2, max_bytes=10_000, name="q")
        queue.append(1)
        queue.append(2)
        with self.assertRaises(MemoryLimitError):
            queue.append(3)
        self.assertEqual(queue.popleft(), 1)
        self.assertEqual(queue.popleft(), 2)
        self.assertEqual(queue.snapshot()["popped"], 2)

    def test_ring_evicts_old_records(self) -> None:
        ring = BoundedRing[int](maxlen=3, name="ring")
        for value in range(5):
            ring.append(value)
        self.assertEqual(ring.list(), [2, 3, 4])
        self.assertEqual(ring.total_appended, 5)
        self.assertEqual(ring.evicted, 2)


if __name__ == "__main__":
    unittest.main()
