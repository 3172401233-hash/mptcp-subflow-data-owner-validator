"""Core domain models for the MPTCP ownership validator."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

VERSION = "1.0.0"

DEFAULT_MSS = 1024
DEFAULT_BASE_DSN = 1_000_000


class SubflowState(str, Enum):
    CONNECTING = "connecting"
    STANDBY = "standby"
    ACTIVE = "active"
    PROBING = "probing"
    FAILED = "failed"
    FENCED = "fenced"
    CLOSED = "closed"


class AddressState(str, Enum):
    ADVERTISED = "advertised"
    ACTIVE = "active"
    REBINDING = "rebinding"
    REMOVED = "removed"
    REVOKED = "revoked"


class MappingState(str, Enum):
    ASSIGNED = "assigned"
    SENT = "sent"
    RETRANSMITTING = "retransmitting"
    SACKED = "sacked"
    ACKED = "acked"
    DELIVERED = "delivered"


class IngestStatus(str, Enum):
    ACCEPTED = "accepted"
    DUPLICATE = "duplicate"
    CONFLICT = "content_conflict"
    FENCED = "fenced"
    INVALID = "invalid"
    MEMORY_LIMIT = "memory_limit"


class ViolationKind(str, Enum):
    CONTENT_CONFLICT = "content_conflict"
    DUPLICATE_WRITE = "duplicate_write"
    ACK_ROLLBACK = "ack_rollback"
    STALE_MAPPING_MUTATION = "stale_mapping_mutation"
    TOKEN_FENCE_BREACH = "token_fence_breach"
    ADDRESS_BLACKHOLE = "address_blackhole"
    DUAL_PATH_DELIVERY = "dual_path_delivery"
    MEMORY_LIMIT = "memory_limit"
    RTO_EXPLOSION = "rto_explosion"
    TENANT_HEAD_OF_LINE_BLOCK = "tenant_head_of_line_block"


@dataclass(frozen=True)
class Endpoint:
    host: str
    port: int

    def __str__(self) -> str:
        return f"{self.host}:{self.port}"

    def memory_cost(self) -> int:
        return 72 + len(self.host.encode()) + len(str(self.port))

    def to_dict(self) -> dict[str, Any]:
        return {"host": self.host, "port": self.port}


@dataclass(frozen=True)
class MemoryLimits:
    max_subflows: int = 16
    max_subflow_bytes: int = 16_384
    max_addresses: int = 32
    max_address_bytes: int = 32_768
    max_mappings: int = 20_000
    max_mapping_bytes: int = 4_000_000
    max_ack_wait_items: int = 512
    max_ack_wait_bytes: int = 1_048_576
    max_retransmit_items: int = 2_048
    max_retransmit_bytes: int = 524_288
    max_event_ring: int = 4_096
    max_violation_ring: int = 1_024


@dataclass
class AddressRecord:
    address_id: str
    endpoint: Endpoint
    state: AddressState = AddressState.ADVERTISED
    generation: int = 1
    sequence: int = 0
    nat_mapping_id: str | None = None
    subflow_id: str | None = None
    observed_at_ms: float = 0.0
    removed_at_ms: float | None = None
    note: str = ""

    def memory_cost(self) -> int:
        return (
            220
            + len(self.address_id.encode())
            + len(self.nat_mapping_id or "")
            + len(self.subflow_id or "")
            + len(self.note)
            + self.endpoint.memory_cost()
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "addressId": self.address_id,
            "endpoint": self.endpoint.to_dict(),
            "state": self.state.value,
            "generation": self.generation,
            "sequence": self.sequence,
            "natMappingId": self.nat_mapping_id,
            "subflowId": self.subflow_id,
            "observedAtMs": self.observed_at_ms,
            "removedAtMs": self.removed_at_ms,
            "note": self.note,
        }


@dataclass
class SubflowRecord:
    subflow_id: str
    connection_id: str
    tenant_id: str
    address_id: str
    local_endpoint: Endpoint
    remote_endpoint: Endpoint
    role: str = "backup"
    state: SubflowState = SubflowState.STANDBY
    path_generation: int = 1
    srtt_ms: float = 24.0
    rttvar_ms: float = 4.0
    rto_ms: float = 120.0
    min_rto_ms: float = 20.0
    max_rto_ms: float = 1_000.0
    timeout_backoff: float = 1.0
    retry_count: int = 0
    max_retries: int = 8
    packets_sent: int = 0
    packets_received: int = 0
    bytes_sent: int = 0
    bytes_received: int = 0
    acked_bytes: int = 0
    created_at_ms: float = 0.0
    activated_at_ms: float | None = None
    failed_at_ms: float | None = None
    recovered_at_ms: float | None = None
    last_activity_ms: float = 0.0
    max_rto_observed_ms: float = 0.0

    def update_rtt(self, sample_ms: float) -> None:
        alpha = 1.0 / 8.0
        beta = 1.0 / 4.0
        self.rttvar_ms = (1.0 - beta) * self.rttvar_ms + beta * abs(
            sample_ms - self.srtt_ms
        )
        self.srtt_ms = (1.0 - alpha) * self.srtt_ms + alpha * sample_ms
        self.rto_ms = min(
            self.max_rto_ms,
            max(self.min_rto_ms, self.srtt_ms + 4.0 * self.rttvar_ms),
        )
        self.max_rto_observed_ms = max(self.max_rto_observed_ms, self.rto_ms)

    def record_timeout(self, now_ms: float) -> float:
        self.retry_count += 1
        self.timeout_backoff = min(8.0, self.timeout_backoff * 2.0)
        self.rto_ms = min(
            self.max_rto_ms,
            max(self.min_rto_ms, self.rto_ms * self.timeout_backoff),
        )
        self.max_rto_observed_ms = max(self.max_rto_observed_ms, self.rto_ms)
        self.last_activity_ms = now_ms
        return self.rto_ms

    def memory_cost(self) -> int:
        return (
            520
            + len(self.subflow_id.encode())
            + len(self.connection_id.encode())
            + len(self.tenant_id.encode())
            + len(self.address_id.encode())
            + self.local_endpoint.memory_cost()
            + self.remote_endpoint.memory_cost()
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "subflowId": self.subflow_id,
            "connectionId": self.connection_id,
            "tenantId": self.tenant_id,
            "addressId": self.address_id,
            "localEndpoint": self.local_endpoint.to_dict(),
            "remoteEndpoint": self.remote_endpoint.to_dict(),
            "role": self.role,
            "state": self.state.value,
            "pathGeneration": self.path_generation,
            "srttMs": round(self.srtt_ms, 3),
            "rttvarMs": round(self.rttvar_ms, 3),
            "rtoMs": round(self.rto_ms, 3),
            "minRtoMs": self.min_rto_ms,
            "maxRtoMs": self.max_rto_ms,
            "timeoutBackoff": self.timeout_backoff,
            "retryCount": self.retry_count,
            "maxRetries": self.max_retries,
            "packetsSent": self.packets_sent,
            "packetsReceived": self.packets_received,
            "bytesSent": self.bytes_sent,
            "bytesReceived": self.bytes_received,
            "ackedBytes": self.acked_bytes,
            "createdAtMs": self.created_at_ms,
            "activatedAtMs": self.activated_at_ms,
            "failedAtMs": self.failed_at_ms,
            "recoveredAtMs": self.recovered_at_ms,
            "maxRtoObservedMs": round(self.max_rto_observed_ms, 3),
        }


@dataclass
class MappingRecord:
    connection_id: str
    dsn: int
    length: int
    digest: str
    owner_subflow_id: str
    mapping_epoch: int
    token_epoch: int
    attempt: int = 1
    state: MappingState = MappingState.ASSIGNED
    created_at_ms: float = 0.0
    updated_at_ms: float = 0.0
    acked_at_ms: float | None = None
    delivered_at_ms: float | None = None

    def memory_cost(self) -> int:
        return (
            180
            + len(self.connection_id.encode())
            + len(self.digest)
            + len(self.owner_subflow_id.encode())
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "connectionId": self.connection_id,
            "dsn": self.dsn,
            "length": self.length,
            "digest": self.digest,
            "ownerSubflowId": self.owner_subflow_id,
            "mappingEpoch": self.mapping_epoch,
            "tokenEpoch": self.token_epoch,
            "attempt": self.attempt,
            "state": self.state.value,
            "createdAtMs": self.created_at_ms,
            "updatedAtMs": self.updated_at_ms,
            "ackedAtMs": self.acked_at_ms,
            "deliveredAtMs": self.delivered_at_ms,
        }


@dataclass
class AckWaitEntry:
    connection_id: str
    dsn: int
    length: int
    digest: str
    subflow_id: str
    token_epoch: int
    mapping_epoch: int
    attempt: int = 1
    sent_at_ms: float = 0.0
    rto_ms: float = 120.0
    rto_deadline_ms: float = 0.0
    queued_retransmit: bool = False

    def memory_cost(self) -> int:
        return (
            240
            + self.length
            + len(self.connection_id.encode())
            + len(self.digest)
            + len(self.subflow_id.encode())
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "connectionId": self.connection_id,
            "dsn": self.dsn,
            "length": self.length,
            "digest": self.digest,
            "subflowId": self.subflow_id,
            "tokenEpoch": self.token_epoch,
            "mappingEpoch": self.mapping_epoch,
            "attempt": self.attempt,
            "sentAtMs": self.sent_at_ms,
            "rtoMs": round(self.rto_ms, 3),
            "rtoDeadlineMs": round(self.rto_deadline_ms, 3),
            "queuedRetransmit": self.queued_retransmit,
        }


@dataclass
class RetransmitItem:
    item_id: str
    connection_id: str
    dsn: int
    length: int
    digest: str
    subflow_id: str
    token_epoch: int
    mapping_epoch: int
    attempt: int
    enqueued_at_ms: float
    due_at_ms: float
    reason: str = "rto"

    def memory_cost(self) -> int:
        return (
            220
            + len(self.item_id.encode())
            + len(self.connection_id.encode())
            + len(self.digest)
            + len(self.subflow_id.encode())
            + len(self.reason)
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "itemId": self.item_id,
            "connectionId": self.connection_id,
            "dsn": self.dsn,
            "length": self.length,
            "digest": self.digest,
            "subflowId": self.subflow_id,
            "tokenEpoch": self.token_epoch,
            "mappingEpoch": self.mapping_epoch,
            "attempt": self.attempt,
            "enqueuedAtMs": self.enqueued_at_ms,
            "dueAtMs": self.due_at_ms,
            "reason": self.reason,
        }


@dataclass
class DataPacket:
    packet_id: str
    connection_id: str
    tenant_id: str
    dsn: int
    length: int
    digest: str
    subflow_id: str
    token_epoch: int
    mapping_epoch: int
    attempt: int
    sent_at_ms: float
    path_generation: int
    is_retransmit: bool = False

    def to_submission(self, received_at_ms: float) -> "DataSubmission":
        return DataSubmission(
            event_id=self.packet_id,
            at_ms=received_at_ms,
            connection_id=self.connection_id,
            tenant_id=self.tenant_id,
            dsn=self.dsn,
            length=self.length,
            digest=self.digest,
            subflow_id=self.subflow_id,
            token_epoch=self.token_epoch,
            mapping_epoch=self.mapping_epoch,
            attempt=self.attempt,
            path_generation=self.path_generation,
        )


@dataclass
class DataSubmission:
    event_id: str
    at_ms: float
    connection_id: str
    tenant_id: str
    dsn: int
    length: int
    digest: str
    subflow_id: str
    token_epoch: int
    mapping_epoch: int
    attempt: int = 1
    path_generation: int = 1


@dataclass
class AckPacket:
    packet_id: str
    at_ms: float
    connection_id: str
    tenant_id: str
    subflow_id: str
    ack_dsn: int
    token_epoch: int
    mapping_epoch: int
    sack_dsns: list[int] = field(default_factory=list)


@dataclass
class Violation:
    at_ms: float
    kind: ViolationKind
    detail: str
    connection_id: str = ""
    tenant_id: str = ""
    dsn: int | None = None
    subflow_id: str | None = None
    severity: str = "error"
    expected: Any = None
    actual: Any = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "atMs": self.at_ms,
            "kind": self.kind.value,
            "detail": self.detail,
            "connectionId": self.connection_id,
            "tenantId": self.tenant_id,
            "dsn": self.dsn,
            "subflowId": self.subflow_id,
            "severity": self.severity,
            "expected": self.expected,
            "actual": self.actual,
        }


@dataclass
class Checkpoint:
    at_ms: float
    name: str
    detail: str = ""
    recovery_ms: float | None = None
    counters: dict[str, int | float] = field(default_factory=dict)
    memory: dict[str, dict[str, int | str]] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "atMs": self.at_ms,
            "name": self.name,
            "detail": self.detail,
            "recoveryMs": self.recovery_ms,
            "counters": self.counters,
            "memory": self.memory,
        }


def canonical_digest(
    connection_id: str,
    dsn: int,
    length: int = DEFAULT_MSS,
    seed: int = 20261210,
) -> str:
    """Return the single canonical content fingerprint for a sequence block."""
    message = f"{seed}|{connection_id}|{dsn}|{length}".encode("utf-8")
    return hashlib.sha256(message).hexdigest()[:20]


def conflict_digest(dsn: int, variant: int = 1) -> str:
    message = f"conflicting-payload|{dsn}|{variant}".encode("utf-8")
    return "bad-" + hashlib.sha256(message).hexdigest()[:16]


def json_default(value: Any) -> Any:
    if isinstance(value, Enum):
        return value.value
    if hasattr(value, "to_dict"):
        return value.to_dict()
    if isinstance(value, (set, tuple)):
        return list(value)
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")
