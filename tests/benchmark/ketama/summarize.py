#!/usr/bin/env python3
"""Extract deterministic audit records and benchmark medians using only stdlib."""

import collections
import json
from pathlib import Path
import statistics


def main():
    root = Path(__file__).resolve().parent
    audits = []
    for line in (root / "audit.txt").read_text().splitlines():
        if "AUDIT " in line:
            audits.append(json.loads(line.split("AUDIT ", 1)[1]))

    runs = collections.defaultdict(list)
    environment = []
    for line in (root / "bench.txt").read_text().splitlines():
        if line.startswith(("goos:", "goarch:", "cpu:", "pkg:")):
            environment.append(line)
        if not line.startswith("BenchmarkAudit"):
            continue
        parts = line.split()
        runs[parts[0]].append({
            "ns_per_op": float(parts[2]),
            "bytes_per_op": int(parts[4]),
            "allocs_per_op": int(parts[6]),
        })

    benchmarks = {}
    for name, values in runs.items():
        benchmarks[name] = {
            "runs": values,
            "median": {
                key: statistics.median(value[key] for value in values)
                for key in values[0]
            },
        }
    output = {
        "benchmark_environment": environment,
        "audit_records": audits,
        "benchmarks": benchmarks,
    }
    (root / "results.json").write_text(
        json.dumps(output, indent=2, ensure_ascii=False) + "\n"
    )
    print(f"Extracted {len(audits)} audit records and {len(benchmarks)} benchmark groups")


if __name__ == "__main__":
    main()
