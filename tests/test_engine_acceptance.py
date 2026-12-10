import unittest

from mptcp_owner_validator.acceptance import evaluate_run
from mptcp_owner_validator.engine import SimulationConfig, run_simulation
from mptcp_owner_validator.metrics import deterministic_fingerprint


class EndToEndContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.config = SimulationConfig(
            seed=11,
            packet_count=12_000,
            background_packets=240,
            background_interval_ms=1.0,
        )
        cls.baseline = run_simulation(config=cls.config, mode="baseline")
        cls.safe = run_simulation(config=cls.config, mode="safe")
        cls.gates = evaluate_run(cls.safe, cls.baseline)

    def test_all_acceptance_gates_pass(self) -> None:
        failed = [
            {"name": gate["name"], "actual": gate["actual"], "threshold": gate["threshold"]}
            for gate in self.gates
            if not gate["pass"]
        ]
        self.assertEqual(failed, [])

    def test_canonical_sequence_and_metrics(self) -> None:
        report = self.safe.report
        self.assertEqual(report["deliveredBytes"], 12_000 * 1024)
        self.assertEqual(report["unrecoveredBytes"], 0)
        self.assertLess(report["applicationLossRate"], 0.0001)
        self.assertLessEqual(report["recoveryMs"], 2_000)
        self.assertGreaterEqual(
            report["throughputBps"] / self.baseline.report["throughputBps"], 0.75
        )
        self.assertLessEqual(
            report["mainLatency"]["p99Ms"]
            / self.baseline.report["mainLatency"]["p99Ms"],
            1.15,
        )

    def test_failure_chain_is_neutralized(self) -> None:
        counters = self.safe.report["counters"]
        self.assertGreater(counters["wireDrops"], 0)
        self.assertGreater(counters["retransmissions"], 0)
        self.assertGreaterEqual(counters["duplicateDataSuppressed"], 1)
        self.assertEqual(counters["conflictsRejected"], 1)
        self.assertEqual(counters["fencedSendRejections"], 1)
        self.assertGreaterEqual(
            self.safe.report["mapping"]["ackRollbackRejections"], 1
        )
        self.assertEqual(counters["addressBlackholes"], 0)
        self.assertEqual(counters["memoryRejections"], 0)
        self.assertEqual(
            [item for item in self.safe.report["violations"] if item["severity"] == "error"],
            [],
        )

    def test_memory_stores_stay_inside_caps(self) -> None:
        for name, snapshot in self.safe.report["memory"].items():
            if "peak_items" in snapshot:
                self.assertLessEqual(snapshot["peak_items"], snapshot["max_items"], name)
                self.assertLessEqual(snapshot["current_items"], snapshot["max_items"], name)
            if "peak_bytes" in snapshot:
                self.assertLessEqual(snapshot["peak_bytes"], snapshot["max_bytes"], name)

    def test_other_tenants_complete(self) -> None:
        for tenant in self.safe.report["backgrounds"]:
            self.assertEqual(tenant["deliveredPackets"], tenant["expectedPackets"])
            self.assertLessEqual(tenant["maxGapMs"], 100.0)

    def test_deterministic_replay_fingerprint(self) -> None:
        replay = run_simulation(config=self.config, mode="safe")
        first = deterministic_fingerprint(self.safe.report)
        second = deterministic_fingerprint(replay.report)
        self.assertEqual(first, second)


if __name__ == "__main__":
    unittest.main()
