"""Acceptance gates and deterministic multi-seed campaign."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Iterable

from .engine import CONNECTION_ID, run_simulation
from .legacy import legacy_contract_gates, run_legacy_incident
from .metrics import deterministic_fingerprint, ratio
from .models import canonical_digest, json_default

CONTRACT = {
    "recoveryMaxMs": 2_000.0,
    "lossRateMaxExclusive": 0.0001,
    "throughputRatioMin": 0.75,
    "p99RatioMax": 1.15,
    "otherTenantThroughputRatioMin": 0.90,
    "otherTenantMaxGapMs": 100.0,
    "rtoMaxMs": 1_000.0,
}


class CampaignReport(dict[str, Any]):
    """JSON-serializable campaign report with a convenience verdict."""

    @property
    def passed(self) -> bool:
        return bool(self.get("overallPassed"))


def _gate(
    name: str,
    passed: bool,
    actual: Any,
    threshold: Any,
    detail: str = "",
) -> dict[str, Any]:
    return {
        "name": name,
        "pass": bool(passed),
        "actual": actual,
        "threshold": threshold,
        "detail": detail,
    }


def _memory_gates(report: dict[str, Any]) -> list[dict[str, Any]]:
    memory = report["memory"]
    specs = [
        ("subflow_memory", memory["subflows"]),
        ("address_memory", memory["addresses"]),
        ("mapping_memory", memory["mapping"]),
        ("receiver_chunk_memory", memory["receiverChunks"]),
        ("ack_wait_memory", memory["ackWait"]),
        ("retransmit_queue_memory", memory["retransmitQueue"]),
    ]
    gates: list[dict[str, Any]] = []
    for name, snapshot in specs:
        max_items = snapshot["max_items"]
        max_bytes = snapshot["max_bytes"]
        ok = (
            snapshot["peak_items"] <= max_items
            and snapshot["current_items"] <= max_items
            and snapshot["peak_bytes"] <= max_bytes
            and snapshot["current_bytes"] <= max_bytes
        )
        gates.append(
            _gate(
                name,
                ok,
                {
                    "peakItems": snapshot["peak_items"],
                    "currentItems": snapshot["current_items"],
                    "peakBytes": snapshot["peak_bytes"],
                    "currentBytes": snapshot["current_bytes"],
                    "rejected": snapshot["rejected"],
                },
                {"maxItems": max_items, "maxBytes": max_bytes},
                f"{snapshot['name']} stays inside explicit bounds",
            )
        )
    rings = [
        ("event_ring_bound", memory["eventRing"]),
        ("violation_ring_bound", memory["violationRing"]),
    ]
    for name, snapshot in rings:
        gates.append(
            _gate(
                name,
                snapshot["current_items"] <= snapshot["max_items"],
                {"currentItems": snapshot["current_items"], "maxItems": snapshot["max_items"]},
                snapshot["max_items"],
            )
        )
    return gates


def evaluate_run(
    safe_result: Any,
    baseline_result: Any,
) -> list[dict[str, Any]]:
    safe = safe_result.report
    baseline = baseline_result.report
    seed = safe["seed"]
    packet_count = safe["config"]["packet_count"]
    mss = safe["config"]["mss"]
    base_dsn = safe["config"]["baseDsn"] if "baseDsn" in safe["config"] else safe["config"]["base_dsn"]
    counters = safe["counters"]
    receiver = safe["receiver"]
    mapping = safe["mapping"]
    gates: list[dict[str, Any]] = []

    expected_bytes = packet_count * mss
    sequence_complete = (
        receiver["deliveredSegments"] == packet_count
        and receiver["expectedDsn"] == base_dsn + packet_count * mss
        and safe["unrecoveredBytes"] == 0
        and safe["applicationLossRate"] < CONTRACT["lossRateMaxExclusive"]
    )
    gates.append(
        _gate(
            "stable_canonical_sequence",
            sequence_complete,
            {
                "deliveredSegments": receiver["deliveredSegments"],
                "expectedDsn": receiver["expectedDsn"],
                "unrecoveredBytes": safe["unrecoveredBytes"],
                "lossRate": safe["applicationLossRate"],
            },
            {
                "packetCount": packet_count,
                "lossRateMaxExclusive": CONTRACT["lossRateMaxExclusive"],
            },
            "one contiguous canonical byte sequence is delivered",
        )
    )
    gates.append(
        _gate(
            "each_dsn_accepted_once",
            receiver["uniqueAccepted"] == packet_count,
            receiver["uniqueAccepted"],
            packet_count,
            "unique DSN inserts equal workload size; duplicates are suppressed",
        )
    )

    digest_mismatches: list[int] = []
    for record in safe_result.engine.mapping.records.values():
        expected_digest = canonical_digest(
            CONNECTION_ID, record.dsn, record.length, seed
        )
        if record.digest != expected_digest:
            digest_mismatches.append(record.dsn)
    gates.append(
        _gate(
            "single_content_per_dsn",
            not digest_mismatches and receiver["conflictSubmissions"] >= 1,
            {
                "digestMismatches": digest_mismatches[:10],
                "conflictSubmissionsRejected": receiver["conflictSubmissions"],
            },
            {"mismatches": 0, "conflictRejectedMin": 1},
            "injected different content is rejected without replacing canonical digest",
        )
    )

    gates.append(
        _gate(
            "duplicate_writes_suppressed",
            counters["duplicateDataSuppressed"] >= 1,
            counters["duplicateDataSuppressed"],
            1,
            "same DSN/content retransmissions do not append twice",
        )
    )
    gates.append(
        _gate(
            "ack_watermark_monotonic",
            mapping["ackRollbackRejections"] >= 1
            and mapping["ackWatermark"] == base_dsn + expected_bytes,
            {
                "ackWatermark": mapping["ackWatermark"],
                "rollbackRejections": mapping["ackRollbackRejections"],
                "duplicateAcks": mapping["duplicateAcks"],
                "lateOldSubflowAcks": counters["lateOldSubflowAcks"],
            },
            {"finalAckDsn": base_dsn + expected_bytes, "rollbackRejectionsMin": 1},
            "late ACKs may advance but never roll back the connection watermark",
        )
    )
    gates.append(
        _gate(
            "token_and_subflow_fence",
            counters["fencedSendRejections"] >= 1
            and counters["fencedSendAttempts"] >= 1,
            {
                "attempts": counters["fencedSendAttempts"],
                "rejections": counters["fencedSendRejections"],
                "fencedDataRejected": counters["fencedDataRejected"],
                "tokenEpoch": mapping["tokenEpoch"],
            },
            {"fencedSendRejectionsMin": 1},
            "old token and fenced old subflow cannot send after rotation",
        )
    )

    unresolved_bad_owner: list[str] = []
    for record in safe_result.engine.mapping.unresolved():
        subflow = safe_result.engine.subflows.get(record.owner_subflow_id)
        if subflow is None or subflow.state.value in {
            "failed",
            "fenced",
            "closed",
        }:
            unresolved_bad_owner.append(
                f"{record.dsn}:{record.owner_subflow_id}:{subflow.state.value if subflow else 'missing'}"
            )
    address_blackholes = counters["addressBlackholes"]
    address_events_ok = (
        counters["addressAddEvents"] >= 3
        and counters["addressRemoveEvents"] >= 1
        and counters["natRebindEvents"] >= 1
    )
    gates.append(
        _gate(
            "address_events_no_blackhole",
            not unresolved_bad_owner
            and address_blackholes == 0
            and address_events_ok,
            {
                "unresolvedBadOwners": unresolved_bad_owner[:10],
                "blackholes": address_blackholes,
                "addressEvents": {
                    "add": counters["addressAddEvents"],
                    "remove": counters["addressRemoveEvents"],
                    "natRebind": counters["natRebindEvents"],
                },
                "addressRegistry": safe["addresses"]["registry"],
            },
            {"badOwners": 0, "blackholes": 0},
            "ADD_ADDR/REMOVE_ADDR/NAT rebind are fenced and mapped atomically",
        )
    )

    recovery_ms = safe["recoveryMs"] or 0.0
    gates.append(
        _gate(
            "path_recovery_within_2s",
            recovery_ms <= CONTRACT["recoveryMaxMs"],
            recovery_ms,
            CONTRACT["recoveryMaxMs"],
            "measured from primary failure to atomic migration commit",
        )
    )

    throughput_ratio = ratio(safe["throughputBps"], baseline["throughputBps"])
    gates.append(
        _gate(
            "throughput_at_least_75_percent",
            throughput_ratio >= CONTRACT["throughputRatioMin"],
            {
                "safeBps": safe["throughputBps"],
                "baselineBps": baseline["throughputBps"],
                "ratio": throughput_ratio,
            },
            CONTRACT["throughputRatioMin"],
            "same workload and deterministic network model",
        )
    )
    p99_ratio = ratio(safe["mainLatency"]["p99Ms"], baseline["mainLatency"]["p99Ms"])
    gates.append(
        _gate(
            "p99_increase_at_most_15_percent",
            p99_ratio <= CONTRACT["p99RatioMax"],
            {
                "safeP99Ms": safe["mainLatency"]["p99Ms"],
                "baselineP99Ms": baseline["mainLatency"]["p99Ms"],
                "ratio": p99_ratio,
                "safeMaxMs": safe["mainLatency"]["maxMs"],
            },
            CONTRACT["p99RatioMax"],
            "only a small bounded retransmit set affects tail samples",
        )
    )
    gates.append(
        _gate(
            "rto_is_bounded",
            safe["maxRtoObservedMs"] <= CONTRACT["rtoMaxMs"]
            and counters["rtoExhausted"] == 0,
            {
                "maxRtoMs": safe["maxRtoObservedMs"],
                "rtoExhausted": counters["rtoExhausted"],
                "subflows": [
                    {
                        "id": item["subflowId"],
                        "rtoMs": item["rtoMs"],
                        "maxRtoObservedMs": item["maxRtoObservedMs"],
                        "retryCount": item["retryCount"],
                    }
                    for item in safe["subflows"]["subflows"]
                ],
            },
            {"maxRtoMs": CONTRACT["rtoMaxMs"], "rtoExhausted": 0},
        )
    )
    rto_queue_recovered = (
        safe["memory"]["retransmitQueue"]["peak_items"] >= 1
        and safe["memory"]["retransmitQueue"]["rejected"] == 0
        and counters["rtoExhausted"] == 0
        and safe["maxRtoObservedMs"] <= CONTRACT["rtoMaxMs"]
        and safe["applicationLossRate"] < CONTRACT["lossRateMaxExclusive"]
    )
    gates.append(
        _gate(
            "rto_queue_drains_and_recovers",
            rto_queue_recovered,
            {
                "queuePeakItems": safe["memory"]["retransmitQueue"]["peak_items"],
                "queuePopped": safe["memory"]["retransmitQueue"]["popped"],
                "queueRejected": safe["memory"]["retransmitQueue"]["rejected"],
                "rtoExhausted": counters["rtoExhausted"],
                "maxRtoMs": safe["maxRtoObservedMs"],
                "sackBlocks": counters["sackBlocks"],
                "retransmissions": counters["retransmissions"],
            },
            {
                "queuePeakItemsMin": 1,
                "queueRejected": 0,
                "rtoExhausted": 0,
                "maxRtoMsMax": CONTRACT["rtoMaxMs"],
            },
            "one injected backup loss uses SACK and one bounded RTO retransmission",
        )
    )

    background_gate_rows: list[dict[str, Any]] = []
    background_ok = True
    for bg_safe in safe["backgrounds"]:
        bg_baseline = next(
            item
            for item in baseline["backgrounds"]
            if item["tenantId"] == bg_safe["tenantId"]
        )
        bg_ratio = ratio(bg_safe["throughputBps"], bg_baseline["throughputBps"])
        ok = (
            bg_safe["deliveredPackets"] == bg_safe["expectedPackets"]
            and bg_safe["maxGapMs"] <= CONTRACT["otherTenantMaxGapMs"]
            and bg_ratio >= CONTRACT["otherTenantThroughputRatioMin"]
        )
        background_ok = background_ok and ok
        background_gate_rows.append(
            {
                "tenantId": bg_safe["tenantId"],
                "pass": ok,
                "delivered": f"{bg_safe['deliveredPackets']}/{bg_safe['expectedPackets']}",
                "maxGapMs": bg_safe["maxGapMs"],
                "throughputRatio": bg_ratio,
                "safeThroughputBps": bg_safe["throughputBps"],
                "baselineThroughputBps": bg_baseline["throughputBps"],
            }
        )
    gates.append(
        _gate(
            "other_tenants_keep_transmitting",
            background_ok,
            background_gate_rows,
            {
                "delivery": "complete",
                "maxGapMsMax": CONTRACT["otherTenantMaxGapMs"],
                "throughputRatioMin": CONTRACT["otherTenantThroughputRatioMin"],
            },
            "per-tenant event queues and fair scheduling avoid HOL blocking",
        )
    )

    error_violations = [
        item for item in safe["violations"] if item.get("severity") == "error"
    ]
    gates.append(
        _gate(
            "no_unresolved_error_violations",
            not error_violations,
            error_violations[:10],
            0,
            "rejected attacks are recorded as blocked/rejected, not accepted faults",
        )
    )
    gates.extend(_memory_gates(safe))
    return gates


def _seed_report(seed: int, packet_count: int) -> dict[str, Any]:
    baseline = run_simulation(seed=seed, packet_count=packet_count, mode="baseline")
    safe = run_simulation(seed=seed, packet_count=packet_count, mode="safe")
    gates = evaluate_run(safe, baseline)
    legacy = run_legacy_incident(seed=seed)
    legacy_gates = legacy_contract_gates(legacy)
    return {
        "seed": seed,
        "passed": all(item["pass"] for item in gates),
        "gates": gates,
        "safeReport": safe.report,
        "baselineReport": baseline.report,
        "legacy": legacy.to_dict(),
        "legacyGates": legacy_gates,
        "legacyPassed": all(item["pass"] for item in legacy_gates),
        "fingerprint": deterministic_fingerprint(safe.report),
    }


def run_campaign(
    seeds: Iterable[int] = (7, 42, 101, 20261210),
    packet_count: int = 12_000,
    output_path: str | Path | None = None,
    replay_seed: int = 7,
) -> CampaignReport:
    seed_list = list(seeds)
    seed_reports = [_seed_report(seed, packet_count) for seed in seed_list]

    reference = next(item for item in seed_reports if item["seed"] == replay_seed)
    replay = run_simulation(
        seed=replay_seed, packet_count=packet_count, mode="safe"
    )
    replay_fingerprint = deterministic_fingerprint(replay.report)
    deterministic_replay = {
        "seed": replay_seed,
        "firstFingerprint": reference["fingerprint"],
        "replayFingerprint": replay_fingerprint,
        "pass": reference["fingerprint"] == replay_fingerprint,
    }

    all_gate_rows = [gate for item in seed_reports for gate in item["gates"]]
    failed_gates = [
        {"seed": item["seed"], "gate": gate["name"], "actual": gate["actual"]}
        for item in seed_reports
        for gate in item["gates"]
        if not gate["pass"]
    ]
    legacy_failures = [
        {"seed": item["seed"], "gate": gate["name"]}
        for item in seed_reports
        for gate in item["legacyGates"]
        if not gate["pass"]
    ]
    overall_passed = (
        all(item["passed"] for item in seed_reports)
        and all(item["legacyPassed"] for item in seed_reports)
        and deterministic_replay["pass"]
    )
    report = CampaignReport(
        {
            "schemaVersion": "1.0",
            "task": "mptcp-subflow-data-owner-validator",
            "contract": CONTRACT,
            "packetCount": packet_count,
            "seeds": seed_reports,
            "gateSummary": {
                "total": len(all_gate_rows),
                "passed": sum(1 for gate in all_gate_rows if gate["pass"]),
                "failed": len(failed_gates),
            },
            "failedGates": failed_gates,
            "legacyFailures": legacy_failures,
            "deterministicReplay": deterministic_replay,
            "overallPassed": overall_passed,
        }
    )
    if output_path is not None:
        path = Path(output_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps(report, ensure_ascii=False, indent=2, default=json_default),
            encoding="utf-8",
        )
    return report


def summarize_campaign(report: CampaignReport) -> str:
    lines = [
        "MPTCP 子流数据 owner 验收",
        f"总体结论: {'PASS' if report['overallPassed'] else 'FAIL'}",
        f"门禁: {report['gateSummary']['passed']}/{report['gateSummary']['total']} 通过",
        f"确定性复放: {'一致' if report['deterministicReplay']['pass'] else '不一致'}",
    ]
    for seed_report in report["seeds"]:
        safe = seed_report["safeReport"]
        baseline = seed_report["baselineReport"]
        throughput_ratio = ratio(safe["throughputBps"], baseline["throughputBps"])
        p99_ratio = ratio(
            safe["mainLatency"]["p99Ms"], baseline["mainLatency"]["p99Ms"]
        )
        lines.append(
            f"seed={seed_report['seed']}: recovery={safe['recoveryMs']:.0f}ms "
            f"loss={safe['applicationLossRate']:.8f} "
            f"throughputRatio={throughput_ratio:.4f} "
            f"p99Ratio={p99_ratio:.4f} "
            f"violations={len(safe['violations'])} "
            f"legacy={'PASS' if seed_report['legacyPassed'] else 'FAIL'}"
        )
    if report["failedGates"]:
        lines.append("失败门禁:")
        for item in report["failedGates"][:20]:
            lines.append(f"- seed {item['seed']}: {item['gate']}")
    return "\n".join(lines)
