"""Canonical byte sequence and current ownership mapping."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .bounded import BoundedRing, BoundedTable
from .errors import MemoryLimitError
from .models import (
    AckPacket,
    DEFAULT_BASE_DSN,
    DEFAULT_MSS,
    DataSubmission,
    IngestStatus,
    MappingRecord,
    MappingState,
    MemoryLimits,
)


@dataclass
class AcceptedChunk:
    dsn: int
    length: int
    digest: str
    subflow_id: str
    token_epoch: int
    mapping_epoch: int
    first_seen_ms: float
    delivered: bool = False
    delivered_at_ms: float | None = None

    def memory_cost(self) -> int:
        return (
            190
            + len(self.digest)
            + len(self.subflow_id.encode())
        )


@dataclass
class IngestResult:
    status: IngestStatus
    message: str
    delivered: list[AcceptedChunk] = field(default_factory=list)
    previous_digest: str | None = None

    @property
    def ok(self) -> bool:
        return self.status in {IngestStatus.ACCEPTED, IngestStatus.DUPLICATE}


class CanonicalReceiver:
    """Receiver-side reassembly and one-write-per-DSN guard."""

    def __init__(
        self,
        connection_id: str,
        limits: MemoryLimits | None = None,
        base_dsn: int = DEFAULT_BASE_DSN,
    ) -> None:
        self.connection_id = connection_id
        self.limits = limits or MemoryLimits()
        self.base_dsn = base_dsn
        self.expected_dsn = base_dsn
        self.chunks = BoundedTable[int, AcceptedChunk](
            max_items=self.limits.max_mappings,
            max_bytes=self.limits.max_mapping_bytes,
            name="receiver-sequence-chunks",
        )
        self.unique_accepted = 0
        self.duplicate_submissions = 0
        self.conflict_submissions = 0
        self.fenced_submissions = 0
        self.invalid_submissions = 0
        self.memory_rejections = 0
        self.delivered_segments = 0
        self.delivered_bytes = 0
        self.out_of_order_dsns: set[int] = set()
        self.conflicts: list[dict[str, Any]] = []
        self.duplicate_dsns: list[int] = []

    def ingest(
        self,
        submission: DataSubmission,
        now_ms: float,
        *,
        token_fence_active: bool = False,
        current_token_epoch: int = 0,
    ) -> IngestResult:
        if submission.connection_id != self.connection_id:
            self.invalid_submissions += 1
            return IngestResult(
                IngestStatus.INVALID,
                f"connection mismatch: {submission.connection_id}",
            )
        if submission.length <= 0 or submission.dsn < self.base_dsn:
            self.invalid_submissions += 1
            return IngestResult(
                IngestStatus.INVALID,
                "non-positive length or DSN before connection base",
            )

        existing = self.chunks.get(submission.dsn)
        if existing is not None:
            if existing.digest == submission.digest and existing.length == submission.length:
                self.duplicate_submissions += 1
                self.duplicate_dsns.append(submission.dsn)
                return IngestResult(
                    IngestStatus.DUPLICATE,
                    "same DSN and content already accepted",
                )
            self.conflict_submissions += 1
            record = {
                "atMs": now_ms,
                "dsn": submission.dsn,
                "expectedDigest": existing.digest,
                "actualDigest": submission.digest,
                "existingSubflowId": existing.subflow_id,
                "submittedSubflowId": submission.subflow_id,
                "submittedTokenEpoch": submission.token_epoch,
                "submittedMappingEpoch": submission.mapping_epoch,
            }
            self.conflicts.append(record)
            return IngestResult(
                IngestStatus.CONFLICT,
                "same DSN carries different content",
                previous_digest=existing.digest,
            )

        if token_fence_active and submission.token_epoch < current_token_epoch:
            self.fenced_submissions += 1
            return IngestResult(
                IngestStatus.FENCED,
                "submission uses a rotated connection token",
            )

        if submission.dsn + submission.length <= self.expected_dsn:
            self.duplicate_submissions += 1
            self.duplicate_dsns.append(submission.dsn)
            return IngestResult(
                IngestStatus.DUPLICATE,
                "DSN is below the contiguous delivery watermark",
            )

        chunk = AcceptedChunk(
            dsn=submission.dsn,
            length=submission.length,
            digest=submission.digest,
            subflow_id=submission.subflow_id,
            token_epoch=submission.token_epoch,
            mapping_epoch=submission.mapping_epoch,
            first_seen_ms=now_ms,
        )
        try:
            self.chunks.put(submission.dsn, chunk)
        except MemoryLimitError:
            self.memory_rejections += 1
            return IngestResult(
                IngestStatus.MEMORY_LIMIT,
                "sequence ledger limit reached; apply sender backpressure",
            )

        self.unique_accepted += 1
        self.out_of_order_dsns.add(chunk.dsn)
        delivered = self._advance_contiguous(now_ms)
        return IngestResult(
            IngestStatus.ACCEPTED,
            "accepted unique DSN",
            delivered=delivered,
        )

    def _advance_contiguous(self, now_ms: float) -> list[AcceptedChunk]:
        delivered: list[AcceptedChunk] = []
        while True:
            chunk = self.chunks.get(self.expected_dsn)
            if chunk is None or chunk.delivered:
                break
            chunk.delivered = True
            chunk.delivered_at_ms = now_ms
            self.out_of_order_dsns.discard(chunk.dsn)
            self.expected_dsn += chunk.length
            self.delivered_segments += 1
            self.delivered_bytes += chunk.length
            delivered.append(chunk)
        return delivered

    def is_complete(self, packet_count: int, mss: int = DEFAULT_MSS) -> bool:
        return (
            self.delivered_segments >= packet_count
            and self.expected_dsn >= self.base_dsn + packet_count * mss
        )

    def snapshot(self) -> dict[str, Any]:
        return {
            "expectedDsn": self.expected_dsn,
            "baseDsn": self.base_dsn,
            "uniqueAccepted": self.unique_accepted,
            "duplicateSubmissions": self.duplicate_submissions,
            "conflictSubmissions": self.conflict_submissions,
            "fencedSubmissions": self.fenced_submissions,
            "invalidSubmissions": self.invalid_submissions,
            "memoryRejections": self.memory_rejections,
            "deliveredSegments": self.delivered_segments,
            "deliveredBytes": self.delivered_bytes,
            "ledger": self.chunks.snapshot(),
        }


class MappingLedger:
    """One current mapping record per DSN plus a monotonic ACK watermark."""

    def __init__(
        self,
        connection_id: str,
        limits: MemoryLimits | None = None,
        base_dsn: int = DEFAULT_BASE_DSN,
    ) -> None:
        self.connection_id = connection_id
        self.limits = limits or MemoryLimits()
        self.base_dsn = base_dsn
        self.epoch = 0
        self.token_epoch = 0
        self.ack_watermark = base_dsn
        self.ack_cursor = base_dsn
        self.records = BoundedTable[int, MappingRecord](
            max_items=self.limits.max_mappings,
            max_bytes=self.limits.max_mapping_bytes,
            name="subflow-data-mapping",
        )
        self.ack_updates = 0
        self.duplicate_acks = 0
        self.ack_rollback_rejections = 0
        self.migration_count = 0
        self.reassigned_records = 0
        self.mutation_ring = BoundedRing[dict[str, Any]](64, name="mapping-mutations")

    def assign(
        self,
        dsn: int,
        length: int,
        digest: str,
        subflow_id: str,
        now_ms: float,
        *,
        attempt: int = 1,
        state: MappingState = MappingState.SENT,
    ) -> MappingRecord:
        existing = self.records.get(dsn)
        if existing is not None:
            return existing
        record = MappingRecord(
            connection_id=self.connection_id,
            dsn=dsn,
            length=length,
            digest=digest,
            owner_subflow_id=subflow_id,
            mapping_epoch=self.epoch,
            token_epoch=self.token_epoch,
            attempt=attempt,
            state=state,
            created_at_ms=now_ms,
            updated_at_ms=now_ms,
        )
        self.records.put(dsn, record)
        return record

    def commit_migration(
        self,
        now_ms: float,
        *,
        new_token_epoch: int,
        new_mapping_epoch: int,
        from_subflow_id: str,
        to_subflow_id: str,
    ) -> int:
        self.epoch = max(self.epoch, new_mapping_epoch)
        self.token_epoch = max(self.token_epoch, new_token_epoch)
        self.migration_count += 1
        reassigned = 0
        for record in self.records.values():
            terminal = record.state in {MappingState.ACKED, MappingState.DELIVERED}
            if terminal or record.owner_subflow_id != from_subflow_id:
                continue
            record.owner_subflow_id = to_subflow_id
            record.mapping_epoch = self.epoch
            record.token_epoch = self.token_epoch
            record.state = MappingState.RETRANSMITTING
            record.updated_at_ms = now_ms
            reassigned += 1
        self.reassigned_records += reassigned
        self.mutation_ring.append(
            {
                "atMs": now_ms,
                "type": "migration-commit",
                "fromSubflowId": from_subflow_id,
                "toSubflowId": to_subflow_id,
                "mappingEpoch": self.epoch,
                "tokenEpoch": self.token_epoch,
                "reassigned": reassigned,
            }
        )
        return reassigned

    def record_ack(self, ack: AckPacket, now_ms: float) -> dict[str, Any]:
        if ack.ack_dsn < self.ack_watermark:
            self.ack_rollback_rejections += 1
            self.duplicate_acks += 1
            return {
                "accepted": False,
                "reason": "ack_watermark_rollback",
                "watermark": self.ack_watermark,
                "ackedDsn": ack.ack_dsn,
                "ackedDsns": [],
            }
        if ack.ack_dsn == self.ack_watermark:
            self.duplicate_acks += 1
            return {
                "accepted": False,
                "reason": "duplicate_ack",
                "watermark": self.ack_watermark,
                "ackedDsn": ack.ack_dsn,
                "ackedDsns": [],
            }

        previous = self.ack_watermark
        self.ack_watermark = ack.ack_dsn
        self.ack_updates += 1
        acked_dsns: list[int] = []
        cursor = self.ack_cursor
        while cursor < ack.ack_dsn:
            record = self.records.get(cursor)
            if record is None:
                cursor += DEFAULT_MSS
                continue
            if record.state != MappingState.ACKED:
                record.state = MappingState.ACKED
                record.acked_at_ms = now_ms
                record.updated_at_ms = now_ms
                self.records.put(record.dsn, record)
                acked_dsns.append(record.dsn)
            cursor += record.length
        self.ack_cursor = ack.ack_dsn
        self.mutation_ring.append(
            {
                "atMs": now_ms,
                "type": "ack-advance",
                "subflowId": ack.subflow_id,
                "tokenEpoch": ack.token_epoch,
                "mappingEpoch": ack.mapping_epoch,
                "previousWatermark": previous,
                "watermark": ack.ack_dsn,
                "advancedBytes": ack.ack_dsn - previous,
                "ackedDsns": acked_dsns,
            }
        )
        return {
            "accepted": True,
            "reason": "advanced",
            "previousWatermark": previous,
            "watermark": ack.ack_dsn,
            "advancedBytes": ack.ack_dsn - previous,
            "ackedDsns": acked_dsns,
        }

    def unresolved(self) -> list[MappingRecord]:
        return [
            record
            for record in self.records.values()
            if record.state
            in {
                MappingState.ASSIGNED,
                MappingState.SENT,
                MappingState.RETRANSMITTING,
            }
        ]

    def snapshot(self) -> dict[str, Any]:
        return {
            "epoch": self.epoch,
            "tokenEpoch": self.token_epoch,
            "ackWatermark": self.ack_watermark,
            "ackUpdates": self.ack_updates,
            "duplicateAcks": self.duplicate_acks,
            "ackRollbackRejections": self.ack_rollback_rejections,
            "migrationCount": self.migration_count,
            "reassignedRecords": self.reassigned_records,
            "mappingTable": self.records.snapshot(),
            "recentMutations": self.mutation_ring.list()[-20:],
        }
