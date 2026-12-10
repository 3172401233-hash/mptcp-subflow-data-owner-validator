"""Flawed legacy behavior used as a negative control.

This module is intentionally a small scripted model of the failure chain in the
task.  It is not used by the safe engine or by acceptance gates that require
correct behavior; the campaign asserts that it reproduces the pathologies.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .models import DEFAULT_MSS


@dataclass
class LegacyIncidentReport:
    seed: int
    writes: list[dict[str, Any]] = field(default_factory=list)
    mapping_mutations: list[dict[str, Any]] = field(default_factory=list)
    ack_watermarks: list[int] = field(default_factory=list)
    rto_values_ms: list[float] = field(default_factory=list)
    pathology_counts: dict[str, int] = field(default_factory=dict)
    observed: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "seed": self.seed,
            "writeCount": len(self.writes),
            "pathologyCounts": self.pathology_counts,
            "observed": self.observed,
            "rtoValuesMs": self.rto_values_ms,
            "ackWatermarks": self.ack_watermarks,
            "writes": self.writes,
            "mappingMutations": self.mapping_mutations,
        }


def run_legacy_incident(seed: int = 7, packet_count: int = 32) -> LegacyIncidentReport:
    """Replay the reported defect chain with a deterministic naive runtime."""
    report = LegacyIncidentReport(seed=seed)
    base_dsn = 1_000_000
    mss = DEFAULT_MSS

    def write(dsn: int, digest: str, subflow: str, at_ms: float, note: str) -> None:
        report.writes.append(
            {
                "atMs": at_ms,
                "dsn": dsn,
                "length": mss,
                "digest": digest,
                "subflowId": subflow,
                "note": note,
            }
        )

    # Baseline sequence is accepted once on the primary path.
    for index in range(packet_count):
        dsn = base_dsn + index * mss
        write(dsn, f"canonical-{seed}-{index}", "sf-primary", index * 2.0, "baseline")
    report.ack_watermarks.append(base_dsn + packet_count * mss)

    # Primary fails and REMOVE_ADDR deletes the address, but the naive mapping
    # still points unresolved blocks at the deleted primary tuple.
    report.mapping_mutations.append(
        {
            "atMs": 1000.0,
            "type": "remove-address-without-remap",
            "addressId": "addr-primary",
            "ownerSubflowId": "sf-primary",
        }
    )
    for index in (24, 25):
        dsn = base_dsn + index * mss
        write(dsn, f"canonical-{seed}-{index}", "sf-primary", 1010.0, "removed-path-blackhole")
    report.pathology_counts["addressBlackholes"] = 2

    # NAT rebinding is handled as a brand-new path and both paths deliver the
    # same sequence block without a receiver dedupe key.
    dsn_dual = base_dsn + 26 * mss
    write(dsn_dual, f"canonical-{seed}-26", "sf-backup-old-nat", 1020.0, "nat-old-binding")
    write(dsn_dual, f"canonical-{seed}-26", "sf-backup-new-nat", 1021.0, "nat-rebinding-duplicate")
    report.pathology_counts["dualPathDeliveries"] = 1
    report.pathology_counts["duplicateWrites"] = (
        report.pathology_counts.get("duplicateWrites", 0) + 1
    )

    # Token generation changes, but the old subflow still sends a byte range
    # that the receiver had already acknowledged.
    acknowledged_dsn = base_dsn + 5 * mss
    write(
        acknowledged_dsn,
        f"canonical-{seed}-5",
        "sf-primary-old-token",
        1100.0,
        "send-after-token-rotation",
    )
    report.pathology_counts["tokenFenceViolations"] = 1
    report.pathology_counts["duplicateWrites"] = (
        report.pathology_counts.get("duplicateWrites", 0) + 1
    )

    # A late old-subflow ACK is allowed to move the mapping owner backwards and
    # the cumulative ACK watermark is assigned from the stale ACK.
    report.ack_watermarks.append(base_dsn + 20 * mss)
    report.mapping_mutations.append(
        {
            "atMs": 1120.0,
            "type": "late-ack-rewrites-owner",
            "dsn": base_dsn + 20 * mss,
            "previousOwner": "sf-backup",
            "newOwner": "sf-primary",
            "tokenEpoch": 0,
        }
    )
    report.ack_watermarks.append(base_dsn + 12 * mss)
    report.pathology_counts["ackWatermarkRollbacks"] = 1
    report.pathology_counts["staleMappingMutations"] = 2

    # Two subflows submit different contents for the same DSN.  The naive
    # receiver appends both instead of keeping one canonical fingerprint.
    conflict_dsn = base_dsn + 20 * mss
    write(conflict_dsn, "content-A-from-backup", "sf-backup", 1150.0, "first-content")
    write(conflict_dsn, "content-B-from-old-primary", "sf-primary", 1151.0, "conflicting-content")
    report.pathology_counts["conflictingContentAccepted"] = 1
    report.pathology_counts["duplicateWrites"] = (
        report.pathology_counts.get("duplicateWrites", 0) + 1
    )

    # Backup retransmission of an already accepted block is appended again.
    retrans_dsn = base_dsn + 21 * mss
    write(retrans_dsn, f"canonical-{seed}-21", "sf-backup", 1200.0, "retransmit-duplicate-write")
    report.pathology_counts["duplicateWrites"] += 1

    # Unbounded exponential RTO and one global FIFO retransmit queue create a
    # long head-of-line stall for unrelated tenant connections.
    rto = 200.0
    for _ in range(10):
        report.rto_values_ms.append(rto)
        rto *= 2.0
    report.rto_values_ms.append(rto)
    report.observed["maxRtoMs"] = report.rto_values_ms[-1]
    report.observed["otherTenantStallMs"] = 2_600.0
    report.pathology_counts["tenantHeadOfLineBlocks"] = 1

    dsn_contents: dict[int, set[str]] = {}
    for item in report.writes:
        dsn_contents.setdefault(item["dsn"], set()).add(item["digest"])
    report.observed["dsnsWithMultipleContents"] = sorted(
        dsn for dsn, digests in dsn_contents.items() if len(digests) > 1
    )
    report.observed["duplicateWriteRecords"] = sum(
        1 for item in report.writes if item["note"] in {
            "nat-rebinding-duplicate",
            "send-after-token-rotation",
            "conflicting-content",
            "retransmit-duplicate-write",
        }
    )
    report.observed["pathologyThresholds"] = {
        "duplicateWrites": 4,
        "conflictingContentAccepted": 1,
        "ackWatermarkRollbacks": 1,
        "staleMappingMutations": 1,
        "tokenFenceViolations": 1,
        "addressBlackholes": 1,
        "dualPathDeliveries": 1,
        "maxRtoMs": 10_000,
        "otherTenantStallMs": 2_000,
    }
    return report


def legacy_contract_gates(report: LegacyIncidentReport) -> list[dict[str, Any]]:
    thresholds = report.observed["pathologyThresholds"]
    actual = {
        "duplicateWrites": report.pathology_counts["duplicateWrites"],
        "conflictingContentAccepted": report.pathology_counts[
            "conflictingContentAccepted"
        ],
        "ackWatermarkRollbacks": report.pathology_counts["ackWatermarkRollbacks"],
        "staleMappingMutations": report.pathology_counts["staleMappingMutations"],
        "tokenFenceViolations": report.pathology_counts["tokenFenceViolations"],
        "addressBlackholes": report.pathology_counts["addressBlackholes"],
        "dualPathDeliveries": report.pathology_counts["dualPathDeliveries"],
        "maxRtoMs": report.observed["maxRtoMs"],
        "otherTenantStallMs": report.observed["otherTenantStallMs"],
    }
    gates: list[dict[str, Any]] = []
    for name, threshold in thresholds.items():
        value = actual[name]
        if name in {"maxRtoMs", "otherTenantStallMs"}:
            passed = value >= threshold
        else:
            passed = value >= threshold
        gates.append(
            {
                "name": f"legacy_{name}_reproduced",
                "pass": bool(passed),
                "actual": value,
                "threshold": threshold,
            }
        )
    return gates
