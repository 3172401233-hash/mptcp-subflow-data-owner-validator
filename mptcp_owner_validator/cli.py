"""Command-line interface for the MPTCP ownership validator."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Sequence

from . import __version__
from .acceptance import run_campaign, summarize_campaign
from .engine import run_simulation
from .legacy import run_legacy_incident
from .models import json_default


def _parse_seeds(value: str) -> list[int]:
    return [int(part.strip()) for part in value.split(",") if part.strip()]


def _write_json(path: str | None, payload: object) -> None:
    if path:
        output = Path(path)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2, default=json_default),
            encoding="utf-8",
        )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mptcp-owner-validator",
        description="Deterministic MPTCP migration data-ownership validator.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    subparsers = parser.add_subparsers(dest="command", required=True)

    run_parser = subparsers.add_parser("run", help="run one simulation")
    run_parser.add_argument("--seed", type=int, default=7)
    run_parser.add_argument("--packet-count", type=int, default=12_000)
    run_parser.add_argument("--mode", choices=("safe", "baseline"), default="safe")
    run_parser.add_argument("--json", action="store_true", help="print JSON report")
    run_parser.add_argument("--output", type=str, default=None)

    acceptance_parser = subparsers.add_parser(
        "acceptance", help="run multi-seed acceptance campaign"
    )
    acceptance_parser.add_argument(
        "--seeds", type=_parse_seeds, default=[7, 42, 101, 20261210]
    )
    acceptance_parser.add_argument("--packet-count", type=int, default=12_000)
    acceptance_parser.add_argument(
        "--output", type=str, default="artifacts/mptcp-acceptance.json"
    )
    acceptance_parser.add_argument("--strict", action="store_true")

    demo_parser = subparsers.add_parser("demo", help="run the canonical incident")
    demo_parser.add_argument("--seed", type=int, default=7)
    demo_parser.add_argument("--packet-count", type=int, default=12_000)
    demo_parser.add_argument(
        "--output", type=str, default="artifacts/mptcp-demo-report.json"
    )

    legacy_parser = subparsers.add_parser("legacy", help="print negative-control report")
    legacy_parser.add_argument("--seed", type=int, default=7)
    legacy_parser.add_argument("--output", type=str, default=None)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "run":
        result = run_simulation(
            seed=args.seed,
            packet_count=args.packet_count,
            mode=args.mode,
        )
        _write_json(args.output, result.report)
        if args.json or args.output:
            print(json.dumps(result.report, ensure_ascii=False, default=json_default))
        else:
            safe = result.report
            print(
                f"mode={safe['mode']} seed={safe['seed']} "
                f"delivered={safe['deliveredBytes']}/{safe['expectedBytes']} bytes "
                f"recovery={safe['recoveryMs']}ms "
                f"p99={safe['mainLatency']['p99Ms']}ms"
            )
        return 0

    if args.command == "acceptance":
        report = run_campaign(
            seeds=args.seeds,
            packet_count=args.packet_count,
            output_path=args.output,
        )
        print(summarize_campaign(report))
        if args.output:
            print(f"报告已写入: {args.output}")
        if args.strict and not report["overallPassed"]:
            return 1
        return 0 if report["overallPassed"] else 1

    if args.command == "demo":
        report = run_campaign(
            seeds=[args.seed],
            packet_count=args.packet_count,
            output_path=args.output,
        )
        print(summarize_campaign(report))
        if args.output:
            print(f"演示报告已写入: {args.output}")
        return 0 if report["overallPassed"] else 1

    if args.command == "legacy":
        legacy = run_legacy_incident(seed=args.seed)
        payload = legacy.to_dict()
        _write_json(args.output, payload)
        print(json.dumps(payload, ensure_ascii=False, indent=2, default=json_default))
        return 0

    parser.error(f"unknown command: {args.command}")
    return 2


if __name__ == "__main__":
    sys.exit(main())
