import unittest

from mptcp_owner_validator.legacy import legacy_contract_gates, run_legacy_incident


class LegacyNegativeControlTests(unittest.TestCase):
    def test_legacy_failure_chain_is_reproduced(self) -> None:
        report = run_legacy_incident(seed=7)
        gates = legacy_contract_gates(report)
        failed = [gate for gate in gates if not gate["pass"]]
        self.assertEqual(failed, [])
        self.assertGreaterEqual(report.pathology_counts["duplicateWrites"], 4)
        self.assertEqual(report.pathology_counts["conflictingContentAccepted"], 1)
        self.assertEqual(report.pathology_counts["ackWatermarkRollbacks"], 1)
        self.assertGreaterEqual(report.observed["maxRtoMs"], 10_000)
        self.assertGreaterEqual(report.observed["otherTenantStallMs"], 2_000)
        self.assertTrue(report.observed["dsnsWithMultipleContents"])


if __name__ == "__main__":
    unittest.main()
