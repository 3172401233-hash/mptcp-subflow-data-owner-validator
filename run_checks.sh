#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

python3 --version
python3 -m compileall -q mptcp_owner_validator tests validate.py
python3 -m unittest discover -s tests -p 'test_*.py' -v

python3 -m mptcp_owner_validator acceptance \
  --seeds 7,42,101,20261210 \
  --packet-count 12000 \
  --output artifacts/mptcp-acceptance.json \
  --strict

python3 -m mptcp_owner_validator demo \
  --seed 7 \
  --packet-count 12000 \
  --output artifacts/mptcp-demo-report.json

python3 - <<'PY'
import json
from pathlib import Path

report = json.loads(Path("artifacts/mptcp-acceptance.json").read_text(encoding="utf-8"))
assert report["overallPassed"] is True, report.get("failedGates")
assert report["gateSummary"]["failed"] == 0
assert report["deterministicReplay"]["pass"] is True
print(f"acceptance gates {report['gateSummary']['passed']}/{report['gateSummary']['total']} passed")
PY
