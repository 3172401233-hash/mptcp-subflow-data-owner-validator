import unittest

from mptcp_owner_validator.models import (
    AckPacket,
    DataSubmission,
    IngestStatus,
    MappingState,
    MemoryLimits,
)
from mptcp_owner_validator.sequence import CanonicalReceiver, MappingLedger

CONNECTION = "conn-test"
BASE = 1_000_000
MSS = 1024


def submission(
    index: int,
    digest: str = "canonical",
    *,
    subflow: str = "sf-backup",
    token_epoch: int = 1,
    mapping_epoch: int = 1,
    at_ms: float = 10.0,
) -> DataSubmission:
    dsn = BASE + index * MSS
    return DataSubmission(
        event_id=f"event-{index}-{digest}",
        at_ms=at_ms,
        connection_id=CONNECTION,
        tenant_id="tenant-test",
        dsn=dsn,
        length=MSS,
        digest=digest,
        subflow_id=subflow,
        token_epoch=token_epoch,
        mapping_epoch=mapping_epoch,
    )


class CanonicalReceiverTests(unittest.TestCase):
    def setUp(self) -> None:
        self.receiver = CanonicalReceiver(
            CONNECTION, MemoryLimits(max_mappings=128, max_mapping_bytes=1_000_000), BASE
        )

    def test_contiguous_sequence_delivers_once(self) -> None:
        for index in range(5):
            result = self.receiver.ingest(submission(index), now_ms=index)
            self.assertEqual(result.status, IngestStatus.ACCEPTED)
        self.assertEqual(self.receiver.delivered_segments, 5)
        self.assertEqual(self.receiver.delivered_bytes, 5 * MSS)
        self.assertEqual(self.receiver.expected_dsn, BASE + 5 * MSS)

    def test_same_content_retransmission_is_duplicate(self) -> None:
        first = self.receiver.ingest(submission(0), now_ms=1)
        second = self.receiver.ingest(submission(0), now_ms=2)
        self.assertEqual(first.status, IngestStatus.ACCEPTED)
        self.assertEqual(second.status, IngestStatus.DUPLICATE)
        self.assertEqual(self.receiver.unique_accepted, 1)
        self.assertEqual(self.receiver.delivered_segments, 1)

    def test_different_content_for_same_dsn_is_conflict(self) -> None:
        self.receiver.ingest(submission(0, "content-a"), now_ms=1)
        conflict = self.receiver.ingest(
            submission(0, "content-b", subflow="sf-old", token_epoch=0, mapping_epoch=0),
            now_ms=2,
            token_fence_active=True,
            current_token_epoch=1,
        )
        self.assertEqual(conflict.status, IngestStatus.CONFLICT)
        self.assertEqual(conflict.previous_digest, "content-a")
        self.assertEqual(self.receiver.chunks.require(BASE).digest, "content-a")
        self.assertEqual(self.receiver.conflict_submissions, 1)

    def test_unknown_old_token_is_fenced(self) -> None:
        result = self.receiver.ingest(
            submission(7, "old-content", token_epoch=0, mapping_epoch=0),
            now_ms=3,
            token_fence_active=True,
            current_token_epoch=1,
        )
        self.assertEqual(result.status, IngestStatus.FENCED)
        self.assertEqual(self.receiver.unique_accepted, 0)

    def test_out_of_order_gap_reassembles_when_gap_filled(self) -> None:
        late = self.receiver.ingest(submission(1), now_ms=1)
        self.assertEqual(late.delivered, [])
        self.assertEqual(self.receiver.delivered_segments, 0)
        first = self.receiver.ingest(submission(0), now_ms=2)
        self.assertEqual(len(first.delivered), 2)
        self.assertEqual(self.receiver.delivered_segments, 2)


class MappingLedgerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.ledger = MappingLedger(
            CONNECTION, MemoryLimits(max_mappings=128, max_mapping_bytes=1_000_000), BASE
        )
        for index in range(4):
            self.ledger.assign(
                BASE + index * MSS,
                MSS,
                f"digest-{index}",
                "sf-primary",
                now_ms=index,
            )

    def test_ack_watermark_is_monotonic(self) -> None:
        ack = AckPacket(
            packet_id="ack-1",
            at_ms=10,
            connection_id=CONNECTION,
            tenant_id="tenant-test",
            subflow_id="sf-primary",
            ack_dsn=BASE + 2 * MSS,
            token_epoch=0,
            mapping_epoch=0,
        )
        result = self.ledger.record_ack(ack, now_ms=10)
        self.assertTrue(result["accepted"])
        stale = AckPacket(
            packet_id="ack-2",
            at_ms=11,
            connection_id=CONNECTION,
            tenant_id="tenant-test",
            subflow_id="sf-primary",
            ack_dsn=BASE + MSS,
            token_epoch=0,
            mapping_epoch=0,
        )
        stale_result = self.ledger.record_ack(stale, now_ms=11)
        self.assertFalse(stale_result["accepted"])
        self.assertEqual(self.ledger.ack_watermark, BASE + 2 * MSS)
        self.assertEqual(self.ledger.ack_rollback_rejections, 1)

    def test_migration_reassigns_only_unresolved_owner(self) -> None:
        ack = AckPacket(
            packet_id="ack-old",
            at_ms=5,
            connection_id=CONNECTION,
            tenant_id="tenant-test",
            subflow_id="sf-primary",
            ack_dsn=BASE + MSS,
            token_epoch=0,
            mapping_epoch=0,
        )
        self.ledger.record_ack(ack, now_ms=5)
        reassigned = self.ledger.commit_migration(
            now_ms=1000,
            new_token_epoch=1,
            new_mapping_epoch=1,
            from_subflow_id="sf-primary",
            to_subflow_id="sf-backup",
        )
        self.assertEqual(reassigned, 3)
        acknowledged = self.ledger.records.require(BASE)
        self.assertEqual(acknowledged.state, MappingState.ACKED)
        self.assertEqual(acknowledged.owner_subflow_id, "sf-primary")
        for index in range(1, 4):
            record = self.ledger.records.require(BASE + index * MSS)
            self.assertEqual(record.owner_subflow_id, "sf-backup")
            self.assertEqual(record.mapping_epoch, 1)
            self.assertEqual(record.token_epoch, 1)

    def test_late_ack_does_not_rewrite_owner(self) -> None:
        self.ledger.commit_migration(
            now_ms=1000,
            new_token_epoch=1,
            new_mapping_epoch=1,
            from_subflow_id="sf-primary",
            to_subflow_id="sf-backup",
        )
        late_ack = AckPacket(
            packet_id="late",
            at_ms=1300,
            connection_id=CONNECTION,
            tenant_id="tenant-test",
            subflow_id="sf-primary",
            ack_dsn=BASE + 4 * MSS,
            token_epoch=0,
            mapping_epoch=0,
        )
        self.ledger.record_ack(late_ack, now_ms=1300)
        for index in range(4):
            self.assertEqual(
                self.ledger.records.require(BASE + index * MSS).owner_subflow_id,
                "sf-backup",
            )


if __name__ == "__main__":
    unittest.main()
