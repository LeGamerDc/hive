#!/usr/bin/env python3
"""Extract v2 audit records and repeated benchmarks without altering v1 data."""

import collections
import json
from pathlib import Path
import statistics

root = Path(__file__).resolve().parent
audits = []
for line in (root / "v2-audit.txt").read_text().splitlines():
    if "AUDIT " in line:
        audits.append(json.loads(line.split("AUDIT ", 1)[1]))

runs = collections.defaultdict(list)
environment = []
for file in ("v2-bench.txt", "v2-picker-bench.txt"):
    for line in (root / file).read_text().splitlines():
        if line.startswith(("goos:", "goarch:", "cpu:", "pkg:")):
            if line not in environment:
                environment.append(line)
        if not line.startswith(("BenchmarkV2", "BenchmarkKetamaV2")):
            continue
        parts = line.split()
        runs[parts[0]].append({
            "ns_per_op": float(parts[2]),
            "bytes_per_op": int(parts[4]),
            "allocs_per_op": int(parts[6]),
        })

benchmarks = {
    name: {
        "runs": values,
        "median": {
            key: statistics.median(value[key] for value in values)
            for key in values[0]
        },
    }
    for name, values in runs.items()
}
(root / "v2-results.json").write_text(json.dumps({
    "benchmark_environment": environment,
    "audit_records": audits,
    "benchmarks": benchmarks,
}, indent=2, ensure_ascii=False) + "\n")
print(f"Extracted {len(audits)} v2 audit records and {len(benchmarks)} benchmark groups")
