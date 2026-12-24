#!/usr/bin/env python3
"""Sets the results of perf/micro.sh side by side: the median of every figure over the runs
of each label, and how each label differs from the first.

    python3 -I perf/micro.py <out>/<label> [<out>/<label> ...]

Closed-loop scenarios compare by throughput, open-loop ones (with a rate) by latency.
"""

import glob
import json
import os
import statistics
import sys


def load(directory):
    """Returns {(scenario, operation): {figure: [value per run]}} and {scenario: is open loop}."""
    figures, open_loop = {}, {}
    for path in sorted(glob.glob(os.path.join(directory, "run-*", "*.json"))):
        report = json.load(open(path))
        for entry in report["scenarios"]:
            name = entry["scenario"]["name"]
            open_loop[name] = entry["scenario"].get("rate") is not None
            cpu = {
                label.split(" container CPU")[0]: cores
                for label, cores in entry["resources"].items()
                if "container CPU" in label
            }
            for operation in entry["operations"]:
                kept = figures.setdefault((name, operation["operation"]), {})
                values = {
                    "ops": operation["per_second"],
                    "units": operation["units_per_second"],
                    "per_op": operation["units"] / max(operation["count"], 1),
                    "p50": operation["latency_ms"]["p50"],
                    "p99": operation["latency_ms"]["p99"],
                    "errors": sum(operation["errors"].values()),
                    **{f"cpu {name}": cores for name, cores in cpu.items()},
                }
                for figure, value in values.items():
                    kept.setdefault(figure, []).append(value)
    return figures, open_loop


def median(values):
    return statistics.median(values) if values else float("nan")


def spread(values):
    middle = median(values)
    return (max(values) - min(values)) / middle * 100 if len(values) > 1 and middle else 0.0


def main(directories):
    labels = [os.path.basename(os.path.normpath(directory)) for directory in directories]
    loaded = [load(directory) for directory in directories]
    keys = []
    for figures, _ in loaded:
        keys.extend(key for key in figures if key not in keys)
    print("| Scenario | Operation | Label | Runs | Ops/s | Spread | vs first | Units/op | p50 ms | p99 ms | CPU (cores) | Errors |")
    print("| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: |")
    for key in keys:
        first = None
        for label, (figures, open_loop) in zip(labels, loaded):
            kept = figures.get(key)
            if kept is None:
                continue
            ops, p50 = median(kept["ops"]), median(kept["p50"])
            # Latency is the figure of an open loop: every target does the same work there.
            compared = p50 if open_loop.get(key[0]) else ops
            change = "" if first is None else f"{(compared / first - 1) * 100:+.1f}%"
            first = compared if first is None else first
            cpu = ", ".join(
                f"{figure[4:]} {median(values):.2f}" for figure, values in kept.items() if figure.startswith("cpu ")
            )
            print(
                f"| {key[0]} | {key[1]} | {label} | {len(kept['ops'])} | {ops:,.0f} | {spread(kept['ops']):.1f}% "
                f"| {change} | {median(kept['per_op']):.1f} | {p50:.2f} | {median(kept['p99']):.2f} "
                f"| {cpu} | {sum(kept['errors']):.0f} |"
            )


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    main(sys.argv[1:])
