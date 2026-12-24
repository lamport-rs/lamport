#!/usr/bin/env python3
"""Compares two performance summaries, as perf/README.md says to read them.

    python3 -I perf/compare.py <baseline-summary.md> <candidate-summary.md> [profile.toml]

Throughput is compared on the closed-loop scenarios and p99 latency on the open-loop ones
(those whose profile entry has a `rate`), for every operation both summaries have. A
difference smaller than the larger of the two spreads is marked as within noise.
"""

import re
import sys


def table(path):
    """Reads the operations table of a summary: (scenario, operation) -> figures."""
    rows = {}
    for line in open(path, encoding="utf-8"):
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if len(cells) != 11 or cells[0] in ("Scenario", "---"):
            continue
        try:
            rows[(cells[0], cells[1])] = {
                "ops": float(cells[2]),
                "spread": float(cells[4].rstrip("%")),
                "units": float(cells[5]),
                "p50": float(cells[6]),
                "p99": float(cells[7]),
                "errors": int(cells[10]),
            }
        except ValueError:
            continue
    return rows


def open_loop(profile):
    """The scenarios of a profile that run at a fixed rate."""
    scenarios, current = set(), None
    for line in open(profile, encoding="utf-8"):
        named = re.match(r'^name = "(.*)"$', line)
        if named:
            current = named.group(1)
        elif current and re.match(r"^rate\s*=", line):
            scenarios.add(current)
    return scenarios


def main():
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    baseline, candidate = table(sys.argv[1]), table(sys.argv[2])
    rated = open_loop(sys.argv[3] if len(sys.argv) > 3 else "perf/profiles/baseline.toml")
    print("| Scenario | Operation | Compared | Baseline | Candidate | Change | Verdict |")
    print("| --- | --- | --- | ---: | ---: | ---: | --- |")
    for key, before in baseline.items():
        after = candidate.get(key)
        if after is None:
            continue
        scenario, operation = key
        noise = max(before["spread"], after["spread"])
        if scenario in rated:
            # Lower is better: the change is how much faster the candidate answers.
            measure, was, now = "p99 ms", before["p99"], after["p99"]
            change = (was - now) / was * 100 if was else 0.0
        else:
            measure, was, now = "units/s", before["units"], after["units"]
            change = (now - was) / was * 100 if was else 0.0
        if scenario not in rated and abs(change) <= noise:
            verdict = "within noise"
        elif change >= 0:
            verdict = "better"
        else:
            verdict = "worse"
        if after["errors"]:
            verdict += f", {after['errors']} errors"
        print(f"| {scenario} | {operation} | {measure} | {was:g} | {now:g} | {change:+.0f}% | {verdict} |")


main()
