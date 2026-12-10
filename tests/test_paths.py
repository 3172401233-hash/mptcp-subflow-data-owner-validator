import unittest

from mptcp_owner_validator.models import Endpoint, MemoryLimits, SubflowState
from mptcp_owner_validator.paths import AddressEvent, AddressRegistry, SubflowRegistry


class AddressRegistryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.registry = AddressRegistry(MemoryLimits())
        self.endpoint = Endpoint("10.0.0.1", 5000)

    def test_add_remove_and_nat_rebind(self) -> None:
        add = AddressEvent("add", "addr-1", self.endpoint, 0, generation=1, sequence=1)
        applied, _ = self.registry.apply_add(add)
        self.assertTrue(applied)
        rebind = AddressEvent(
            "nat",
            "addr-1",
            Endpoint("203.0.113.50", 62000),
            100,
            generation=2,
            sequence=2,
            nat_mapping_id="nat-new",
        )
        applied, _ = self.registry.apply_nat_rebind(rebind)
        self.assertTrue(applied)
        record = self.registry.confirm("addr-1", 101)
        self.assertEqual(record.state.value, "active")
        self.assertEqual(str(record.endpoint), "203.0.113.50:62000")

    def test_stale_generation_and_replay_are_rejected(self) -> None:
        self.registry.apply_add(
            AddressEvent("add", "addr-1", self.endpoint, 0, generation=2)
        )
        stale, reason = self.registry.apply_add(
            AddressEvent("add", "addr-1", Endpoint("10.0.0.2", 5000), 1, generation=1)
        )
        self.assertFalse(stale)
        self.assertEqual(reason, "stale-generation")
        replay, reason = self.registry.apply_remove(
            AddressEvent("remove", "addr-1", self.endpoint, 2, generation=2)
        )
        self.assertTrue(replay)
        duplicate, reason = self.registry.apply_remove(
            AddressEvent("remove", "addr-1", self.endpoint, 3, generation=2)
        )
        self.assertFalse(duplicate)
        self.assertEqual(reason, "duplicate-remove")
        revived, reason = self.registry.apply_add(
            AddressEvent("add", "addr-1", self.endpoint, 4, generation=2)
        )
        self.assertFalse(revived)
        self.assertEqual(reason, "duplicate-generation")
        newer, _ = self.registry.apply_add(
            AddressEvent("add", "addr-1", self.endpoint, 5, generation=3)
        )
        self.assertTrue(newer)


class SubflowRegistryTests(unittest.TestCase):
    def test_choose_lowest_rtt_backup(self) -> None:
        addresses = AddressRegistry(MemoryLimits())
        addresses.apply_add(
            AddressEvent("add", "addr-a", Endpoint("10.0.0.1", 1), 0)
        )
        addresses.confirm("addr-a", 0)
        registry = SubflowRegistry(MemoryLimits())
        from mptcp_owner_validator.models import SubflowRecord

        registry.add(
            SubflowRecord(
                "sf-slow",
                "conn",
                "tenant",
                "addr-a",
                Endpoint("10.0.0.1", 1),
                Endpoint("203.0.113.1", 443),
                role="backup",
                state=SubflowState.STANDBY,
                srtt_ms=40,
            )
        )
        registry.add(
            SubflowRecord(
                "sf-fast",
                "conn",
                "tenant",
                "addr-a",
                Endpoint("10.0.0.1", 1),
                Endpoint("203.0.113.1", 443),
                role="new",
                state=SubflowState.STANDBY,
                srtt_ms=12,
            )
        )
        chosen = registry.choose_backup(addresses)
        self.assertEqual(chosen.subflow_id, "sf-fast")


if __name__ == "__main__":
    unittest.main()
