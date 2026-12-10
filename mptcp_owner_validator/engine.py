"""Deterministic discrete-event MPTCP migration simulator and validator."""

from __future__ import annotations

import dataclasses
import heapq
import random
from dataclasses import dataclass, field
from typing import Any

from .bounded import BoundedQueue, BoundedRing, BoundedTable
from .metrics import LatencySummary
from .models import (
    AckPacket,
    AddressRecord,
    AddressState,
    Checkpoint,
    DataPacket,
    DEFAULT_BASE_DSN,
    DEFAULT_MSS,
    Endpoint,
    MemoryLimits,
    MappingState,
    RetransmitItem,
    SubflowRecord,
    SubflowState,
    Violation,
    ViolationKind,
    canonical_digest,
    conflict_digest,
)
from .paths import AddressEvent, AddressRegistry, SubflowRegistry
from .sequence import CanonicalReceiver, MappingLedger

CONNECTION_ID = "conn-mobile-79787"
TENANT_A = "tenant-mobile"
SERVER_ENDPOINT = Endpoint("203.0.113.10", 443)


@dataclass(frozen=True)
class SimulationConfig:
    seed: int = 7
    packet_count: int = 12_000
    mss: int = DEFAULT_MSS
    base_dsn: int = DEFAULT_BASE_DSN
    send_interval_ms: float = 1.0
    first_send_ms: float = 0.0
    horizon_ms: float = 20_000.0
    maintenance_interval_ms: float = 2.0
    ack_delay_ms: float = 2.0
    loss_probability: float = 0.0
    background_packets: int = 1_800
    background_interval_ms: float = 2.0
    background_tenants: tuple[str, ...] = ("tenant-b", "tenant-c")


@dataclass
class BackgroundFlow:
    tenant_id: str
    connection_id: str
    packet_count: int
    interval_ms: float
    rng: random.Random
    sent: int = 0
    delivered: int = 0
    bytes_delivered: int = 0
    latencies_ms: list[float] = field(default_factory=list)
    delivery_times_ms: list[float] = field(default_factory=list)
    gaps_ms: list[float] = field(default_factory=list)
    first_sent_at_ms: float | None = None
    last_delivery_at_ms: float | None = None
    last_delivery_gap_at_ms: float | None = None


@dataclass
class SimulationResult:
    config: SimulationConfig
    report: dict[str, Any]
    engine: "MPTCPMigrationEngine"


class MPTCPMigrationEngine:
    """Event-driven reference implementation of the safe ownership rules."""

    def __init__(
        self,
        config: SimulationConfig | None = None,
        limits: MemoryLimits | None = None,
    ) -> None:
        self.config = config or SimulationConfig()
        self.limits = limits or MemoryLimits()
        self.rng = random.Random(self.config.seed * 7919 + 17)
        self.heap: list[tuple[float, int, str, dict[str, Any]]] = []
        self.event_order = 0
        self.now = 0.0
        self.report: dict[str, Any] = {}

        self.addresses = AddressRegistry(self.limits)
        self.subflows = SubflowRegistry(self.limits)
        self.receiver = CanonicalReceiver(
            CONNECTION_ID, self.limits, self.config.base_dsn
        )
        self.mapping = MappingLedger(
            CONNECTION_ID, self.limits, self.config.base_dsn
        )
        self.ack_wait = BoundedTable[int, Any](
            max_items=self.limits.max_ack_wait_items,
            max_bytes=self.limits.max_ack_wait_bytes,
            name="wait-ack-queue",
        )
        self.retransmit_queue = BoundedQueue[RetransmitItem](
            max_items=self.limits.max_retransmit_items,
            max_bytes=self.limits.max_retransmit_bytes,
            name="retransmit-queue",
        )
        self.event_log = BoundedRing[dict[str, Any]](
            self.limits.max_event_ring, name="event-log"
        )
        self.violations = BoundedRing[Violation](
            self.limits.max_violation_ring, name="violations"
        )
        self.checkpoints: list[Checkpoint] = []
        self.backgrounds: dict[str, BackgroundFlow] = {}

        self.forced_drop_dsns: set[int] = set()

        self.counters: dict[str, int] = {
            "eventsProcessed": 0,
            "packetsSent": 0,
            "dataAccepted": 0,
            "duplicateDataSuppressed": 0,
            "conflictsRejected": 0,
            "fencedDataRejected": 0,
            "acksReceived": 0,
            "duplicateAcks": 0,
            "lateOldSubflowAcks": 0,
            "retransmissions": 0,
            "wireDrops": 0,
            "addressAddEvents": 0,
            "addressRemoveEvents": 0,
            "natRebindEvents": 0,
            "fencedSendAttempts": 0,
            "fencedSendRejections": 0,
            "lateAckInjections": 0,
            "staleAckInjections": 0,
            "duplicateDataInjections": 0,
            "conflictDataInjections": 0,
            "memoryRejections": 0,
            "addressBlackholes": 0,
            "rtoExhausted": 0,
            "backupLossInjections": 0,
            "sackBlocks": 0,
        }
        self.latency_samples_ms: list[float] = []
        self.delivery_times_ms: list[float] = []
        self.first_send_at_ms: float | None = None
        self.active_subflow_id = "sf-primary"
        self.failure_at_ms: float | None = None
        self.cutover_at_ms: float | None = None
        self.recovery_ms: float | None = None
        self.migration_pending = False
        self._packet_seq = 0
        self._retx_seq = 0

    # ------------------------------------------------------------------ setup

    def setup(self, mode: str = "safe") -> None:
        if mode not in {"safe", "baseline"}:
            raise ValueError(f"unknown simulation mode: {mode}")
        self._setup_primary_path()
        self._setup_background_flows()

        self.schedule(self.config.first_send_ms, "traffic", {"index": 0})
        self.schedule(0.0, "maintenance", {})
        for tenant_id, flow in self.backgrounds.items():
            self.schedule(0.0, "bg_send", {"tenant": tenant_id, "index": 0})

        if mode == "safe":
            self._schedule_incident()
        else:
            self._schedule_baseline_paths()

        self.add_checkpoint("setup-complete", f"mode={mode}")

    def _setup_primary_path(self) -> None:
        address = AddressRecord(
            address_id="addr-primary",
            endpoint=Endpoint("10.0.0.1", 52_000),
            state=AddressState.ACTIVE,
            generation=1,
            sequence=1,
            subflow_id="sf-primary",
            observed_at_ms=0.0,
        )
        self.addresses.addresses.put(address.address_id, address)
        primary = SubflowRecord(
            subflow_id="sf-primary",
            connection_id=CONNECTION_ID,
            tenant_id=TENANT_A,
            address_id="addr-primary",
            local_endpoint=address.endpoint,
            remote_endpoint=SERVER_ENDPOINT,
            role="primary",
            state=SubflowState.ACTIVE,
            srtt_ms=20.0,
            rttvar_ms=3.0,
            rto_ms=250.0,
            min_rto_ms=20.0,
            max_rto_ms=1_000.0,
            created_at_ms=0.0,
            activated_at_ms=0.0,
        )
        self.subflows.add(primary)

    def _setup_background_flows(self) -> None:
        for offset, tenant_id in enumerate(self.config.background_tenants, start=11):
            self.backgrounds[tenant_id] = BackgroundFlow(
                tenant_id=tenant_id,
                connection_id=f"conn-{tenant_id}",
                packet_count=self.config.background_packets,
                interval_ms=self.config.background_interval_ms,
                rng=random.Random(self.config.seed * 10_003 + offset),
            )

    def _schedule_baseline_paths(self) -> None:
        self.schedule(200.0, "address_add", self._backup_add_payload())
        self.schedule(700.0, "address_add", self._wifi_add_payload())

    def _schedule_incident(self) -> None:
        self.schedule(200.0, "address_add", self._backup_add_payload())
        self.schedule(700.0, "address_add", self._wifi_add_payload())

        self.schedule(1_000.0, "path_failure", {"subflowId": "sf-primary"})
        self.schedule(
            1_000.0,
            "address_remove",
            {
                "addressId": "addr-primary",
                "endpoint": Endpoint("10.0.0.1", 52_000),
                "generation": 2,
                "sequence": 3,
                "subflowId": "sf-primary",
            },
        )
        self.schedule(1_000.0, "address_add", self._new_5g_add_payload())
        self.schedule(
            1_000.0,
            "nat_rebind",
            {
                "addressId": "addr-backup",
                "endpoint": Endpoint("203.0.113.50", 62_010),
                "generation": 2,
                "sequence": 4,
                "natMappingId": "nat-backup-79787-new",
                "subflowId": "sf-backup",
                "probeDelayMs": 180.0,
                "rttSampleMs": 22.5,
            },
        )
        self.schedule(
            1_200.0,
            "migration_commit",
            {
                "fromSubflowId": "sf-primary",
                "toSubflowId": "sf-backup",
                "tokenEpoch": 1,
                "mappingEpoch": 1,
            },
        )
        self.schedule(1_320.0, "inject_late_ack", {"subflowId": "sf-primary"})
        self.schedule(1_420.0, "inject_stale_ack", {})
        self.schedule(1_520.0, "inject_fenced_send", {"index": 1000})
        self.schedule(1_620.0, "inject_duplicate_data", {"index": 500})
        self.schedule(1_720.0, "inject_conflict_data", {"index": 1200})
        self.schedule(4_210.0, "inject_backup_loss", {"index": 4000})

    def _backup_add_payload(self) -> dict[str, Any]:
        return {
            "addressId": "addr-backup",
            "endpoint": Endpoint("203.0.113.50", 61_000),
            "generation": 1,
            "sequence": 10,
            "natMappingId": "nat-backup-79787-old",
            "subflowId": "sf-backup",
            "role": "backup",
            "rttMs": 22.0,
            "rttvarMs": 2.5,
        }

    def _wifi_add_payload(self) -> dict[str, Any]:
        return {
            "addressId": "addr-wifi-home",
            "endpoint": Endpoint("192.168.1.20", 52_002),
            "generation": 1,
            "sequence": 11,
            "subflowId": "sf-wifi-home",
            "role": "new",
            "rttMs": 14.0,
            "rttvarMs": 2.0,
        }

    def _new_5g_add_payload(self) -> dict[str, Any]:
        return {
            "addressId": "addr-new-5g",
            "endpoint": Endpoint("172.16.0.20", 52_003),
            "generation": 1,
            "sequence": 12,
            "subflowId": "sf-new-5g",
            "role": "new",
            "rttMs": 16.0,
            "rttvarMs": 2.5,
            "connecting": True,
            "probeDelayMs": 90.0,
            "rttSampleMs": 17.0,
        }

    # ------------------------------------------------------------- event loop

    def schedule(self, at_ms: float, kind: str, payload: dict[str, Any]) -> None:
        heapq.heappush(
            self.heap, (float(at_ms), self.event_order, kind, payload)
        )
        self.event_order += 1

    def run(self) -> dict[str, Any]:
        while self.heap:
            at_ms, _order, kind, payload = heapq.heappop(self.heap)
            if at_ms > self.config.horizon_ms:
                break
            self.now = float(at_ms)
            handler = getattr(self, f"handle_{kind}", None)
            if handler is None:
                raise RuntimeError(f"no handler for event kind {kind}")
            handler(payload)
            self.counters["eventsProcessed"] += 1
            if self.is_complete():
                break
        self.report = self.build_report()
        return self.report

    def is_complete(self) -> bool:
        main_complete = self.receiver.is_complete(
            self.config.packet_count, self.config.mss
        )
        background_complete = all(
            flow.delivered >= flow.packet_count for flow in self.backgrounds.values()
        )
        return (
            main_complete
            and background_complete
            and len(self.ack_wait) == 0
            and len(self.retransmit_queue) == 0
        )

    def log_event(self, kind: str, **details: Any) -> None:
        self.event_log.append({"atMs": round(self.now, 3), "kind": kind, **details})

    def add_checkpoint(
        self,
        name: str,
        detail: str = "",
        recovery_ms: float | None = None,
    ) -> None:
        self.checkpoints.append(
            Checkpoint(
                at_ms=round(self.now, 3),
                name=name,
                detail=detail,
                recovery_ms=recovery_ms,
                counters=dict(self.counters),
                memory=self.memory_snapshot(),
            )
        )

    def add_violation(
        self,
        kind: ViolationKind,
        detail: str,
        *,
        severity: str = "error",
        dsn: int | None = None,
        subflow_id: str | None = None,
        expected: Any = None,
        actual: Any = None,
    ) -> None:
        self.violations.append(
            Violation(
                at_ms=self.now,
                kind=kind,
                detail=detail,
                connection_id=CONNECTION_ID,
                tenant_id=TENANT_A,
                dsn=dsn,
                subflow_id=subflow_id,
                severity=severity,
                expected=expected,
                actual=actual,
            )
        )

    def memory_snapshot(self) -> dict[str, dict[str, Any]]:
        return {
            "subflows": self.subflows.subflows.snapshot(),
            "addresses": self.addresses.addresses.snapshot(),
            "mapping": self.mapping.records.snapshot(),
            "receiverChunks": self.receiver.chunks.snapshot(),
            "ackWait": self.ack_wait.snapshot(),
            "retransmitQueue": self.retransmit_queue.snapshot(),
            "eventRing": self.event_log.snapshot(),
            "violationRing": self.violations.snapshot(),
        }

    # -------------------------------------------------------------- traffic

    def segment_fingerprint(self, index: int) -> tuple[int, int, str]:
        dsn = self.config.base_dsn + index * self.config.mss
        digest = canonical_digest(
            CONNECTION_ID, dsn, self.config.mss, self.config.seed
        )
        return dsn, self.config.mss, digest

    def handle_traffic(self, payload: dict[str, Any]) -> None:
        index = int(payload["index"])
        if index >= self.config.packet_count:
            return
        sent = self.send_new_segment(index)
        if sent:
            next_at = self.now + self.config.send_interval_ms
            self.schedule(next_at, "traffic", {"index": index + 1})
        else:
            self.schedule(self.now + 1.0, "traffic", {"index": index})

    def authorize_send(
        self,
        subflow: SubflowRecord | None,
        token_epoch: int,
        mapping_epoch: int,
    ) -> tuple[bool, str]:
        if subflow is None:
            return False, "unknown-subflow"
        if subflow.state in {
            SubflowState.FAILED,
            SubflowState.FENCED,
            SubflowState.CLOSED,
        }:
            return False, f"subflow-{subflow.state.value}"
        if token_epoch < self.mapping.token_epoch:
            return False, "stale-token-epoch"
        if mapping_epoch < self.mapping.epoch:
            return False, "stale-mapping-epoch"
        return True, "ok"

    def send_new_segment(self, index: int) -> bool:
        dsn, length, digest = self.segment_fingerprint(index)
        subflow = self.subflows.get(self.active_subflow_id)
        authorized, reason = self.authorize_send(
            subflow, self.mapping.token_epoch, self.mapping.epoch
        )
        if not authorized:
            self.log_event(
                "send-backpressure",
                index=index,
                subflowId=self.active_subflow_id,
                reason=reason,
            )
            return False
        assert subflow is not None
        if self.first_send_at_ms is None:
            self.first_send_at_ms = self.now

        self.mapping.assign(
            dsn,
            length,
            digest,
            subflow.subflow_id,
            self.now,
            state=MappingState.SENT,
        )
        entry = self._make_wait_entry(
            dsn=dsn,
            length=length,
            digest=digest,
            subflow_id=subflow.subflow_id,
            attempt=1,
            rto_ms=subflow.rto_ms,
        )
        try:
            self.ack_wait.put(dsn, entry)
        except MemoryLimitError:
            self.counters["memoryRejections"] += 1
            return False

        packet = self._make_packet(
            dsn=dsn,
            length=length,
            digest=digest,
            subflow_id=subflow.subflow_id,
            token_epoch=self.mapping.token_epoch,
            mapping_epoch=self.mapping.epoch,
            attempt=1,
            path_generation=subflow.path_generation,
            is_retransmit=False,
        )
        self.emit_packet(packet, subflow)
        return True

    def _make_wait_entry(
        self,
        *,
        dsn: int,
        length: int,
        digest: str,
        subflow_id: str,
        attempt: int,
        rto_ms: float,
    ) -> Any:
        from .models import AckWaitEntry

        return AckWaitEntry(
            connection_id=CONNECTION_ID,
            dsn=dsn,
            length=length,
            digest=digest,
            subflow_id=subflow_id,
            token_epoch=self.mapping.token_epoch,
            mapping_epoch=self.mapping.epoch,
            attempt=attempt,
            sent_at_ms=self.now,
            rto_ms=rto_ms,
            rto_deadline_ms=self.now + rto_ms,
        )

    def _make_packet(
        self,
        *,
        dsn: int,
        length: int,
        digest: str,
        subflow_id: str,
        token_epoch: int,
        mapping_epoch: int,
        attempt: int,
        path_generation: int,
        is_retransmit: bool,
    ) -> DataPacket:
        packet_id = f"pkt-{self._packet_seq:08d}"
        self._packet_seq += 1
        return DataPacket(
            packet_id=packet_id,
            connection_id=CONNECTION_ID,
            tenant_id=TENANT_A,
            dsn=dsn,
            length=length,
            digest=digest,
            subflow_id=subflow_id,
            token_epoch=token_epoch,
            mapping_epoch=mapping_epoch,
            attempt=attempt,
            sent_at_ms=self.now,
            path_generation=path_generation,
            is_retransmit=is_retransmit,
        )

    def emit_packet(self, packet: DataPacket, subflow: SubflowRecord) -> None:
        subflow.packets_sent += 1
        subflow.bytes_sent += packet.length
        subflow.last_activity_ms = self.now
        self.counters["packetsSent"] += 1
        if subflow.max_rto_observed_ms < subflow.rto_ms:
            subflow.max_rto_observed_ms = subflow.rto_ms

        delay_ms = self.path_delay_ms(packet)
        if self.should_drop(packet, delay_ms):
            self.counters["wireDrops"] += 1
            self.log_event(
                "packet-dropped",
                packetId=packet.packet_id,
                dsn=packet.dsn,
                subflowId=packet.subflow_id,
                attempt=packet.attempt,
                reason="path-failure-or-loss",
            )
            return
        self.schedule(
            self.now + delay_ms,
            "data_arrival",
            {"packet": packet},
        )

    def path_delay_ms(self, packet: DataPacket) -> float:
        base = {
            "sf-primary": 20.0,
            "sf-backup": 21.2,
            "sf-wifi-home": 14.0,
            "sf-new-5g": 16.0,
        }.get(packet.subflow_id, 22.0)
        jitter = self.rng.uniform(-0.25, 0.65)
        return max(1.0, base + jitter)

    def should_drop(self, packet: DataPacket, delay_ms: float) -> bool:
        if self.config.loss_probability > 0 and self.rng.random() < self.config.loss_probability:
            return True
        return False

    def is_failed_path_arrival_drop(self, packet: DataPacket) -> bool:
        return (
            packet.subflow_id == "sf-primary"
            and self.failure_at_ms is not None
            and self.now >= self.failure_at_ms
            and packet.attempt == 1
        )

    # ------------------------------------------------------------- data rx

    def handle_data_arrival(self, payload: dict[str, Any]) -> None:
        packet: DataPacket = payload["packet"]
        forced_loss = packet.dsn in self.forced_drop_dsns and packet.attempt == 1
        if not payload.get("allow_failed_path_drop", False) and (
            forced_loss or self.is_failed_path_arrival_drop(packet)
        ):
            self.counters["wireDrops"] += 1
            if forced_loss:
                self.forced_drop_dsns.discard(packet.dsn)
            self.log_event(
                "packet-dropped-at-arrival",
                packetId=packet.packet_id,
                dsn=packet.dsn,
                subflowId=packet.subflow_id,
                attempt=packet.attempt,
                atMs=self.now,
            )
            return
        subflow = self.subflows.get(packet.subflow_id)
        if subflow is not None:
            subflow.packets_received += 1
            subflow.bytes_received += packet.length
            subflow.last_activity_ms = self.now

        submission = packet.to_submission(self.now)
        result = self.receiver.ingest(
            submission,
            self.now,
            token_fence_active=self.mapping.token_epoch > 0,
            current_token_epoch=self.mapping.token_epoch,
        )
        if result.status.value == "accepted":
            self.counters["dataAccepted"] += 1
            for chunk in result.delivered:
                mapping_record = self.mapping.records.get(chunk.dsn)
                if mapping_record is not None:
                    latency = max(0.0, self.now - mapping_record.created_at_ms)
                    self.latency_samples_ms.append(latency)
                    self.delivery_times_ms.append(self.now)
                    mapping_record.state = MappingState.DELIVERED
                    mapping_record.delivered_at_ms = self.now
                    self.mapping.records.put(chunk.dsn, mapping_record)
                else:
                    self.latency_samples_ms.append(0.0)
                    self.delivery_times_ms.append(self.now)
        elif result.status.value == "duplicate":
            self.counters["duplicateDataSuppressed"] += 1
            self.log_event(
                "duplicate-data-suppressed",
                dsn=packet.dsn,
                subflowId=packet.subflow_id,
                attempt=packet.attempt,
            )
        elif result.status.value == "content_conflict":
            self.counters["conflictsRejected"] += 1
            self.counters["conflictDataInjections"] += 0
            self.add_violation(
                ViolationKind.CONTENT_CONFLICT,
                result.message,
                severity="rejected",
                dsn=packet.dsn,
                subflow_id=packet.subflow_id,
                expected=result.previous_digest,
                actual=packet.digest,
            )
            self.log_event(
                "content-conflict-rejected",
                dsn=packet.dsn,
                subflowId=packet.subflow_id,
                expected=result.previous_digest,
                actual=packet.digest,
            )
        elif result.status.value == "fenced":
            self.counters["fencedDataRejected"] += 1
            self.add_violation(
                ViolationKind.TOKEN_FENCE_BREACH,
                result.message,
                severity="blocked",
                dsn=packet.dsn,
                subflow_id=packet.subflow_id,
            )
        elif result.status.value == "memory_limit":
            self.counters["memoryRejections"] += 1
            self.add_violation(
                ViolationKind.MEMORY_LIMIT,
                result.message,
                severity="error",
                dsn=packet.dsn,
            )

        self.schedule_ack(packet)

    def schedule_ack(self, packet: DataPacket) -> None:
        sack_dsns = sorted(self.receiver.out_of_order_dsns)[-32:]
        ack = AckPacket(
            packet_id=f"ack-{self._packet_seq:08d}",
            at_ms=self.now,
            connection_id=CONNECTION_ID,
            tenant_id=TENANT_A,
            subflow_id=packet.subflow_id,
            ack_dsn=self.receiver.expected_dsn,
            token_epoch=self.mapping.token_epoch,
            mapping_epoch=self.mapping.epoch,
            sack_dsns=sack_dsns,
        )
        self._packet_seq += 1
        delay = self.config.ack_delay_ms + (packet.dsn % 5) * 0.15
        self.schedule(self.now + delay, "ack_arrival", {"ack": ack})

    def handle_ack_arrival(self, payload: dict[str, Any]) -> None:
        self.process_ack(payload["ack"])

    def process_ack(self, ack: AckPacket) -> dict[str, Any]:
        result = self.mapping.record_ack(ack, self.now)
        for dsn in result.get("ackedDsns", []):
            entry = self.ack_wait.pop(dsn)
            if entry is None:
                continue
            subflow = self.subflows.get(entry.subflow_id)
            sample = self.now - entry.sent_at_ms
            if subflow is not None and 0.0 < sample < 10_000.0:
                subflow.update_rtt(sample)
                subflow.acked_bytes += entry.length
        for dsn in getattr(ack, "sack_dsns", []):
            record = self.mapping.records.get(dsn)
            if record is not None and record.state in {
                MappingState.ASSIGNED,
                MappingState.SENT,
                MappingState.RETRANSMITTING,
            }:
                record.state = MappingState.SACKED
                record.updated_at_ms = self.now
                self.mapping.records.put(dsn, record)
            entry = self.ack_wait.pop(dsn)
            if entry is not None:
                self.counters["sackBlocks"] += 1
                subflow = self.subflows.get(entry.subflow_id)
                if subflow is not None:
                    subflow.acked_bytes += entry.length
        self.counters["acksReceived"] += 1
        if not result["accepted"]:
            self.counters["duplicateAcks"] += 1
        if ack.subflow_id == "sf-primary" and self.cutover_at_ms is not None:
            self.counters["lateOldSubflowAcks"] += 1
        self.log_event(
            "ack-processed",
            subflowId=ack.subflow_id,
            ackDsn=ack.ack_dsn,
            accepted=result["accepted"],
            reason=result["reason"],
            tokenEpoch=ack.token_epoch,
            mappingEpoch=ack.mapping_epoch,
        )
        return result

    # -------------------------------------------------------------- timers

    def handle_maintenance(self, _payload: dict[str, Any]) -> None:
        self.scan_rto_timeouts()
        self.drain_retransmit_queue()
        if self.now < self.config.horizon_ms:
            self.schedule(
                self.now + self.config.maintenance_interval_ms,
                "maintenance",
                {},
            )

    def scan_rto_timeouts(self) -> None:
        if self.migration_pending:
            return
        for entry in self.ack_wait.values():
            if entry.queued_retransmit or self.now < entry.rto_deadline_ms:
                continue
            subflow = self.subflows.get(entry.subflow_id)
            if subflow is None:
                continue
            subflow.record_timeout(self.now)
            entry.queued_retransmit = True
            item = RetransmitItem(
                item_id=f"retx-{self._retx_seq:08d}",
                connection_id=CONNECTION_ID,
                dsn=entry.dsn,
                length=entry.length,
                digest=entry.digest,
                subflow_id=entry.subflow_id,
                token_epoch=entry.token_epoch,
                mapping_epoch=entry.mapping_epoch,
                attempt=entry.attempt,
                enqueued_at_ms=self.now,
                due_at_ms=self.now,
                reason="rto",
            )
            self._retx_seq += 1
            try:
                self.retransmit_queue.append(item)
            except MemoryLimitError:
                self.counters["memoryRejections"] += 1
                entry.queued_retransmit = False

    def drain_retransmit_queue(self) -> None:
        while self.retransmit_queue:
            item = self.retransmit_queue.peek()
            if item is None or item.due_at_ms > self.now:
                break
            self.retransmit_queue.popleft()
            entry = self.ack_wait.get(item.dsn)
            if entry is None or entry.attempt != item.attempt:
                continue
            target_id = self.active_subflow_id
            if not self.dispatch_retransmit(entry, self.now, target_id, "rto"):
                entry.queued_retransmit = False

    def dispatch_retransmit(
        self,
        entry: Any,
        now_ms: float,
        target_subflow_id: str,
        reason: str,
    ) -> bool:
        subflow = self.subflows.get(target_subflow_id)
        authorized, _reason = self.authorize_send(
            subflow, self.mapping.token_epoch, self.mapping.epoch
        )
        if not authorized:
            return False
        assert subflow is not None
        if entry.attempt >= subflow.max_retries:
            self.counters["rtoExhausted"] += 1
            self.add_violation(
                ViolationKind.RTO_EXPLOSION,
                f"DSN {entry.dsn} exceeded {subflow.max_retries} attempts",
                dsn=entry.dsn,
                subflow_id=target_subflow_id,
                severity="error",
            )
            return False

        entry.attempt += 1
        entry.subflow_id = target_subflow_id
        entry.token_epoch = self.mapping.token_epoch
        entry.mapping_epoch = self.mapping.epoch
        entry.sent_at_ms = now_ms
        entry.rto_ms = subflow.rto_ms
        entry.rto_deadline_ms = now_ms + subflow.rto_ms
        entry.queued_retransmit = False
        self.ack_wait.put(entry.dsn, entry)

        mapping_record = self.mapping.records.get(entry.dsn)
        if mapping_record is not None:
            mapping_record.owner_subflow_id = target_subflow_id
            mapping_record.mapping_epoch = self.mapping.epoch
            mapping_record.token_epoch = self.mapping.token_epoch
            mapping_record.attempt = entry.attempt
            mapping_record.state = MappingState.RETRANSMITTING
            mapping_record.updated_at_ms = now_ms
            self.mapping.records.put(entry.dsn, mapping_record)

        packet = self._make_packet(
            dsn=entry.dsn,
            length=entry.length,
            digest=entry.digest,
            subflow_id=target_subflow_id,
            token_epoch=entry.token_epoch,
            mapping_epoch=entry.mapping_epoch,
            attempt=entry.attempt,
            path_generation=subflow.path_generation,
            is_retransmit=True,
        )
        self.counters["retransmissions"] += 1
        self.emit_packet(packet, subflow)
        self.log_event(
            "retransmission-sent",
            dsn=entry.dsn,
            attempt=entry.attempt,
            subflowId=target_subflow_id,
            reason=reason,
        )
        return True

    # -------------------------------------------------------- address events

    @staticmethod
    def _endpoint(value: Any) -> Endpoint:
        if isinstance(value, Endpoint):
            return value
        return Endpoint(host=str(value["host"]), port=int(value["port"]))

    def handle_address_add(self, payload: dict[str, Any]) -> None:
        endpoint = self._endpoint(payload["endpoint"])
        event = AddressEvent(
            kind="add",
            address_id=str(payload["addressId"]),
            endpoint=endpoint,
            at_ms=self.now,
            generation=int(payload.get("generation", 1)),
            sequence=int(payload.get("sequence", 0)),
            nat_mapping_id=payload.get("natMappingId"),
            subflow_id=payload.get("subflowId"),
        )
        applied, reason = self.addresses.apply_add(event)
        self.counters["addressAddEvents"] += int(applied)
        address = self.addresses.get(event.address_id)
        if address is not None and address.state == AddressState.ADVERTISED:
            self.addresses.confirm(event.address_id, self.now)

        subflow_id = payload.get("subflowId")
        if subflow_id and self.subflows.get(str(subflow_id)) is None:
            state = (
                SubflowState.CONNECTING
                if payload.get("connecting")
                else SubflowState.STANDBY
            )
            record = SubflowRecord(
                subflow_id=str(subflow_id),
                connection_id=CONNECTION_ID,
                tenant_id=TENANT_A,
                address_id=event.address_id,
                local_endpoint=endpoint,
                remote_endpoint=SERVER_ENDPOINT,
                role=str(payload.get("role", "backup")),
                state=state,
                srtt_ms=float(payload.get("rttMs", 24.0)),
                rttvar_ms=float(payload.get("rttvarMs", 4.0)),
                rto_ms=max(20.0, float(payload.get("rttMs", 24.0)) + 16.0),
                created_at_ms=self.now,
            )
            self.subflows.add(record)
            probe_delay = payload.get("probeDelayMs")
            if probe_delay is not None:
                self.schedule(
                    self.now + float(probe_delay),
                    "probe_response",
                    {
                        "subflowId": str(subflow_id),
                        "addressId": event.address_id,
                        "rttSampleMs": float(payload.get("rttSampleMs", record.srtt_ms)),
                    },
                )
        self.log_event(
            "address-add",
            addressId=event.address_id,
            endpoint=str(endpoint),
            applied=applied,
            reason=reason,
        )

    def handle_address_remove(self, payload: dict[str, Any]) -> None:
        event = AddressEvent(
            kind="remove",
            address_id=str(payload["addressId"]),
            endpoint=self._endpoint(payload["endpoint"]),
            at_ms=self.now,
            generation=int(payload.get("generation", 1)),
            sequence=int(payload.get("sequence", 0)),
            subflow_id=payload.get("subflowId"),
        )
        applied, reason = self.addresses.apply_remove(event)
        self.counters["addressRemoveEvents"] += int(applied)
        subflow_id = payload.get("subflowId")
        if subflow_id:
            subflow = self.subflows.get(str(subflow_id))
            if subflow is not None and subflow.state not in {
                SubflowState.FAILED,
                SubflowState.FENCED,
                SubflowState.CLOSED,
            }:
                self.subflows.set_state(str(subflow_id), SubflowState.FAILED, self.now)
        self.log_event(
            "address-remove",
            addressId=event.address_id,
            applied=applied,
            reason=reason,
        )

    def handle_nat_rebind(self, payload: dict[str, Any]) -> None:
        endpoint = self._endpoint(payload["endpoint"])
        event = AddressEvent(
            kind="nat-rebind",
            address_id=str(payload["addressId"]),
            endpoint=endpoint,
            at_ms=self.now,
            generation=int(payload.get("generation", 1)),
            sequence=int(payload.get("sequence", 0)),
            nat_mapping_id=payload.get("natMappingId"),
            subflow_id=payload.get("subflowId"),
        )
        applied, reason = self.addresses.apply_nat_rebind(event)
        self.counters["natRebindEvents"] += int(applied)
        subflow_id = str(payload["subflowId"])
        subflow = self.subflows.require(subflow_id)
        subflow.local_endpoint = endpoint
        subflow.address_id = event.address_id
        subflow.path_generation += 1
        self.subflows.set_state(subflow_id, SubflowState.PROBING, self.now)
        probe_delay = float(payload.get("probeDelayMs", 0.0))
        if probe_delay > 0:
            self.schedule(
                self.now + probe_delay,
                "probe_response",
                {
                    "subflowId": subflow_id,
                    "addressId": event.address_id,
                    "rttSampleMs": float(payload.get("rttSampleMs", subflow.srtt_ms)),
                },
            )
        self.log_event(
            "nat-rebind",
            addressId=event.address_id,
            endpoint=str(endpoint),
            mappingId=event.nat_mapping_id,
            pathGeneration=subflow.path_generation,
            applied=applied,
            reason=reason,
        )

    def handle_probe_response(self, payload: dict[str, Any]) -> None:
        subflow_id = str(payload["subflowId"])
        address_id = str(payload["addressId"])
        subflow = self.subflows.require(subflow_id)
        sample = float(payload.get("rttSampleMs", subflow.srtt_ms))
        subflow.update_rtt(sample)
        self.subflows.set_state(subflow_id, SubflowState.STANDBY, self.now)
        self.addresses.confirm(address_id, self.now)
        self.add_checkpoint(
            f"probe-{subflow_id}-ok",
            f"NAT/address probe succeeded with RTT {sample:.1f}ms",
        )
        self.log_event(
            "probe-response",
            subflowId=subflow_id,
            addressId=address_id,
            rttMs=sample,
            rtoMs=round(subflow.rto_ms, 2),
        )

    def handle_path_failure(self, payload: dict[str, Any]) -> None:
        subflow_id = str(payload["subflowId"])
        self.failure_at_ms = self.now
        self.migration_pending = True
        self.subflows.set_state(subflow_id, SubflowState.FAILED, self.now)
        self.add_checkpoint(
            "primary-path-failed",
            f"{subflow_id} reported failure; backup selection begins",
        )
        self.log_event("path-failure", subflowId=subflow_id)

    def handle_migration_commit(self, payload: dict[str, Any]) -> None:
        if self.cutover_at_ms is not None:
            return
        self.migration_pending = False
        source_id = str(payload["fromSubflowId"])
        target_id = str(payload["toSubflowId"])
        token_epoch = int(payload.get("tokenEpoch", 1))
        mapping_epoch = int(payload.get("mappingEpoch", 1))

        reassigned = self.mapping.commit_migration(
            self.now,
            new_token_epoch=token_epoch,
            new_mapping_epoch=mapping_epoch,
            from_subflow_id=source_id,
            to_subflow_id=target_id,
        )
        for entry in self.ack_wait.values():
            if entry.subflow_id == source_id:
                entry.subflow_id = target_id
                entry.token_epoch = self.mapping.token_epoch
                entry.mapping_epoch = self.mapping.epoch
                self.ack_wait.put(entry.dsn, entry)

        self.subflows.set_state(source_id, SubflowState.FENCED, self.now)
        target = self.subflows.require(target_id)
        target.path_generation += 1
        self.subflows.set_state(target_id, SubflowState.ACTIVE, self.now)
        source_address = self.addresses.get("addr-primary")
        if source_address is not None:
            source_address.state = AddressState.REVOKED
            source_address.removed_at_ms = self.now
            self.addresses.addresses.put(source_address.address_id, source_address)

        self.active_subflow_id = target_id
        self.cutover_at_ms = self.now
        self.recovery_ms = (
            self.now - self.failure_at_ms if self.failure_at_ms is not None else 0.0
        )

        outstanding = list(self.ack_wait.values())
        for entry in outstanding:
            self.dispatch_retransmit(entry, self.now, target_id, "migration-cutover")

        self.add_checkpoint(
            "migration-commit",
            f"mapping epoch {self.mapping.epoch}, token epoch "
            f"{self.mapping.token_epoch}; reassigned {reassigned} DSNs; "
            f"{len(outstanding)} outstanding blocks retransmitted",
            recovery_ms=self.recovery_ms,
        )
        self.log_event(
            "migration-commit",
            source=source_id,
            target=target_id,
            mappingEpoch=self.mapping.epoch,
            tokenEpoch=self.mapping.token_epoch,
            reassigned=reassigned,
            outstanding=len(outstanding),
            recoveryMs=self.recovery_ms,
        )

    # ------------------------------------------------------------- chaos io

    def handle_inject_late_ack(self, payload: dict[str, Any]) -> None:
        candidates = [entry.dsn + entry.length for entry in self.ack_wait.values()]
        ack_dsn = int(payload.get("ackDsn", max(candidates, default=self.mapping.ack_watermark)))
        ack = AckPacket(
            packet_id=f"inject-late-ack-{self._packet_seq:08d}",
            at_ms=self.now,
            connection_id=CONNECTION_ID,
            tenant_id=TENANT_A,
            subflow_id=str(payload.get("subflowId", "sf-primary")),
            ack_dsn=ack_dsn,
            token_epoch=0,
            mapping_epoch=0,
        )
        self.counters["lateAckInjections"] += 1
        self.process_ack(ack)
        self.add_checkpoint(
            "late-old-ack-isolated",
            f"old subflow ACK advanced/duplicated watermark to {ack_dsn}; "
            "owner records were not rewritten",
        )

    def handle_inject_stale_ack(self, _payload: dict[str, Any]) -> None:
        ack_dsn = self.config.base_dsn + 16 * self.config.mss
        ack = AckPacket(
            packet_id=f"inject-stale-ack-{self._packet_seq:08d}",
            at_ms=self.now,
            connection_id=CONNECTION_ID,
            tenant_id=TENANT_A,
            subflow_id="sf-primary",
            ack_dsn=ack_dsn,
            token_epoch=0,
            mapping_epoch=0,
        )
        self.counters["staleAckInjections"] += 1
        result = self.process_ack(ack)
        self.add_checkpoint(
            "stale-ack-rejected",
            f"low-watermark ACK rejected: {result['reason']}",
        )

    def handle_inject_fenced_send(self, payload: dict[str, Any]) -> None:
        preferred = int(payload.get("index", 1000))
        index = max(0, min(preferred, self.config.packet_count - 1))
        dsn, length, digest = self.segment_fingerprint(index)
        source = self.subflows.get("sf-primary")
        authorized, reason = self.authorize_send(source, token_epoch=0, mapping_epoch=0)
        self.counters["fencedSendAttempts"] += 1
        if not authorized:
            self.counters["fencedSendRejections"] += 1
            self.add_violation(
                ViolationKind.TOKEN_FENCE_BREACH,
                f"old subflow send for DSN {dsn} blocked after token rotation: {reason}",
                severity="blocked",
                dsn=dsn,
                subflow_id="sf-primary",
                expected="current token and non-fenced subflow",
                actual=reason,
            )
        self.add_checkpoint(
            "fenced-old-send-blocked",
            f"index={index}, dsn={dsn}, authorized={authorized}, reason={reason}",
        )

    def handle_inject_duplicate_data(self, payload: dict[str, Any]) -> None:
        preferred = int(payload.get("index", 500))
        index = max(0, min(preferred, self.config.packet_count - 1))
        dsn, length, digest = self.segment_fingerprint(index)
        packet = DataPacket(
            packet_id=f"inject-duplicate-{index}",
            connection_id=CONNECTION_ID,
            tenant_id=TENANT_A,
            dsn=dsn,
            length=length,
            digest=digest,
            subflow_id="sf-backup",
            token_epoch=self.mapping.token_epoch,
            mapping_epoch=self.mapping.epoch,
            attempt=2,
            sent_at_ms=self.now,
            path_generation=1,
            is_retransmit=True,
        )
        self.counters["duplicateDataInjections"] += 1
        self.handle_data_arrival({"packet": packet})
        self.add_checkpoint("duplicate-backup-write-suppressed", f"dsn={dsn}")

    def handle_inject_conflict_data(self, payload: dict[str, Any]) -> None:
        preferred = int(payload.get("index", 1200))
        index = max(0, min(preferred, self.config.packet_count - 1))
        dsn, length, _canonical = self.segment_fingerprint(index)
        packet = DataPacket(
            packet_id=f"inject-conflict-{index}",
            connection_id=CONNECTION_ID,
            tenant_id=TENANT_A,
            dsn=dsn,
            length=length,
            digest=conflict_digest(dsn, 1),
            subflow_id="sf-primary",
            token_epoch=0,
            mapping_epoch=0,
            attempt=1,
            sent_at_ms=self.now,
            path_generation=1,
            is_retransmit=False,
        )
        self.counters["conflictDataInjections"] += 1
        self.handle_data_arrival({"packet": packet, "allow_failed_path_drop": True})
        self.add_checkpoint("conflicting-content-rejected", f"dsn={dsn}")

    def handle_inject_backup_loss(self, payload: dict[str, Any]) -> None:
        preferred = int(payload.get("index", 4000))
        index = max(0, min(preferred, self.config.packet_count - 1))
        dsn, _length, _digest = self.segment_fingerprint(index)
        self.forced_drop_dsns.add(dsn)
        self.counters["backupLossInjections"] += 1
        self.add_checkpoint(
            "backup-path-loss-injected",
            f"dsn={dsn} will time out and use the bounded retransmit queue",
        )

    # ---------------------------------------------------------- background

    def handle_bg_send(self, payload: dict[str, Any]) -> None:
        tenant_id = str(payload["tenant"])
        flow = self.backgrounds[tenant_id]
        index = int(payload["index"])
        if index >= flow.packet_count:
            return
        flow.sent += 1
        if flow.first_sent_at_ms is None:
            flow.first_sent_at_ms = self.now
        delay = flow.rng.uniform(12.0, 26.0)
        self.schedule(
            self.now + delay,
            "bg_deliver",
            {
                "tenant": tenant_id,
                "index": index,
                "sentAtMs": self.now,
                "length": self.config.mss,
            },
        )
        self.schedule(
            self.now + flow.interval_ms,
            "bg_send",
            {"tenant": tenant_id, "index": index + 1},
        )

    def handle_bg_deliver(self, payload: dict[str, Any]) -> None:
        tenant_id = str(payload["tenant"])
        flow = self.backgrounds[tenant_id]
        sent_at = float(payload["sentAtMs"])
        length = int(payload["length"])
        flow.delivered += 1
        flow.bytes_delivered += length
        flow.latencies_ms.append(max(0.0, self.now - sent_at))
        flow.delivery_times_ms.append(self.now)
        if flow.last_delivery_gap_at_ms is not None:
            flow.gaps_ms.append(self.now - flow.last_delivery_gap_at_ms)
        flow.last_delivery_gap_at_ms = self.now
        flow.last_delivery_at_ms = self.now

    # ---------------------------------------------------------------- report

    def background_report(self, flow: BackgroundFlow) -> dict[str, Any]:
        latency = LatencySummary.from_samples(flow.latencies_ms).to_dict()
        duration = max(
            1.0,
            (flow.last_delivery_at_ms or self.now)
            - (flow.first_sent_at_ms or 0.0),
        )
        return {
            "tenantId": flow.tenant_id,
            "connectionId": flow.connection_id,
            "expectedPackets": flow.packet_count,
            "sentPackets": flow.sent,
            "deliveredPackets": flow.delivered,
            "deliveredBytes": flow.bytes_delivered,
            "throughputBps": round(flow.bytes_delivered * 1000.0 / duration, 2),
            "maxGapMs": round(max(flow.gaps_ms, default=0.0), 3),
            "latency": latency,
        }

    def build_report(self) -> dict[str, Any]:
        main_latency = LatencySummary.from_samples(self.latency_samples_ms)
        last_delivery = max(self.delivery_times_ms, default=self.first_send_at_ms or 0.0)
        first_send = self.first_send_at_ms or 0.0
        duration_ms = max(1.0, last_delivery - first_send)
        delivered_bytes = self.receiver.delivered_bytes
        expected_bytes = self.config.packet_count * self.config.mss
        max_rto = max(
            (record.max_rto_observed_ms for record in self.subflows.subflows.values()),
            default=0.0,
        )
        return {
            "mode": getattr(self, "_mode", "safe"),
            "seed": self.config.seed,
            "config": dataclasses.asdict(self.config),
            "clockEndMs": round(self.now, 3),
            "failureAtMs": self.failure_at_ms,
            "cutoverAtMs": self.cutover_at_ms,
            "recoveryMs": self.recovery_ms,
            "expectedBytes": expected_bytes,
            "deliveredBytes": delivered_bytes,
            "unrecoveredBytes": max(0, expected_bytes - delivered_bytes),
            "applicationLossRate": round(
                max(0, expected_bytes - delivered_bytes) / max(1, expected_bytes),
                12,
            ),
            "transferDurationMs": round(duration_ms, 3),
            "throughputBps": round(delivered_bytes * 1000.0 / duration_ms, 2),
            "mainLatency": main_latency.to_dict(),
            "maxRtoObservedMs": round(max_rto, 3),
            "counters": dict(self.counters),
            "receiver": self.receiver.snapshot(),
            "mapping": self.mapping.snapshot(),
            "addresses": self.addresses.snapshot(),
            "subflows": self.subflows.snapshot(),
            "memory": self.memory_snapshot(),
            "backgrounds": [
                self.background_report(flow)
                for flow in self.backgrounds.values()
            ],
            "checkpoints": [checkpoint.to_dict() for checkpoint in self.checkpoints],
            "violations": [violation.to_dict() for violation in self.violations],
        }


def run_simulation(
    seed: int = 7,
    packet_count: int = 12_000,
    mode: str = "safe",
    config: SimulationConfig | None = None,
    limits: MemoryLimits | None = None,
) -> SimulationResult:
    """Run one deterministic baseline or incident simulation."""
    chosen_config = config or SimulationConfig(seed=seed, packet_count=packet_count)
    if config is None:
        chosen_config = SimulationConfig(seed=seed, packet_count=packet_count)
    engine = MPTCPMigrationEngine(chosen_config, limits)
    engine._mode = mode  # type: ignore[attr-defined]
    engine.setup(mode)
    report = engine.run()
    report["mode"] = mode
    return SimulationResult(config=chosen_config, report=report, engine=engine)
