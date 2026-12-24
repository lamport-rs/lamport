#!/usr/bin/env python3
"""Lays the slow seconds of a run over the checkpoints of its database.

    python3 -I perf/stalls.py <directory of a report> [--over MILLISECONDS]

A report's directory, named as the report without its extension, holds for every scenario the
timeline the load generator wrote (<scenario>.timeline.csv) and the database's log that
perf/run.sh kept (<scenario>.database.log). For every scenario this prints the checkpoints the
log names, and every second in which an operation took longer than --over (100 ms by default),
with the checkpoint that was running while that operation was.

An operation is on the timeline in the second it ended in. It was under way from that long
before, so it meets a checkpoint if the two overlap anywhere in that time.
"""

import csv
import datetime
import pathlib
import re
import sys

CHECKPOINT = re.compile(
    r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(?:\.\d+)?) (\S+) \[\d+\] LOG:\s+checkpoint (starting|complete): (.*)$"
)
SECONDS = re.compile(r"(write|sync|total)=([\d.]+) s")


def checkpoints(log):
    """The checkpoints a database log names: start, end (None while running), reason, timings."""
    found, zones = [], set()
    for line in log.read_text(encoding="utf-8", errors="replace").splitlines():
        match = CHECKPOINT.match(line)
        if not match:
            continue
        stamp, zone, event, rest = match.groups()
        zones.add(zone)
        at = datetime.datetime.fromisoformat(stamp).replace(tzinfo=datetime.timezone.utc)
        if event == "starting":
            found.append({"start": at, "end": None, "reason": rest.strip(), "timings": {}})
        elif found and found[-1]["end"] is None:
            found[-1]["end"] = at
            found[-1]["timings"] = {name: float(value) for name, value in SECONDS.findall(rest)}
    if zones - {"UTC"}:
        print(f"warning: {log.name} is not in UTC ({', '.join(sorted(zones))}); times will not line up", file=sys.stderr)
    return found


def timeline(path):
    """The rows of a timeline, with the time each second started and the span its slowest operation covers."""
    rows = []
    with open(path, encoding="utf-8", newline="") as file:
        for row in csv.DictReader(file):
            start = datetime.datetime.fromisoformat(row["time"].replace("Z", "+00:00"))
            slowest = float(row["slowest_ms"])
            rows.append(
                {
                    "second": int(row["second"]),
                    "start": start,
                    "operation": row["operation"],
                    "done": int(row["done"]),
                    "slowest": slowest,
                    "from": start - datetime.timedelta(milliseconds=slowest),
                    "until": start + datetime.timedelta(seconds=1),
                }
            )
    return rows


def meets(row, checkpoint):
    """Whether the slowest operation of a row was under way while the checkpoint ran."""
    return row["from"] <= (checkpoint["end"] or datetime.datetime.max.replace(tzinfo=datetime.timezone.utc)) and (
        checkpoint["start"] <= row["until"]
    )


def clock(at):
    return at.strftime("%H:%M:%S")


def scenario(name, rows, found, over):
    print(f"## {name}\n")
    # The log starts with the database: only what ran during the scenario belongs here.
    if rows:
        first, last = rows[0]["start"], rows[-1]["until"]
        found = [checkpoint for checkpoint in found if checkpoint["start"] <= last and (checkpoint["end"] or last) >= first]
    if found:
        print("| Checkpoint started | Reason | Lasted (s) | Writing (s) | Syncing (s) | Slowest operation meanwhile (ms) |")
        print("| --- | --- | ---: | ---: | ---: | ---: |")
        for checkpoint in found:
            during = [row["slowest"] for row in rows if meets(row, checkpoint)]
            timings = checkpoint["timings"]
            lasted = f"{timings['total']:.2f}" if "total" in timings else "still running"
            worst = f"{max(during):.0f}" if during else "–"
            print(
                f"| {clock(checkpoint['start'])} | {checkpoint['reason']} | {lasted} "
                f"| {timings.get('write', 0):.2f} | {timings.get('sync', 0):.2f} | {worst} |"
            )
        print()
    else:
        print("No checkpoint in the database's log.\n")

    slow = [row for row in rows if row["slowest"] > over]
    inside = 0
    if slow:
        print("| Second | Time | Operation | Slowest (ms) | Done | Checkpoint meanwhile |")
        print("| ---: | --- | --- | ---: | ---: | --- |")
        for row in slow:
            running = [checkpoint["reason"] for checkpoint in found if meets(row, checkpoint)]
            inside += bool(running)
            print(
                f"| {row['second']} | {clock(row['start'])} | {row['operation']} | {row['slowest']:.0f} "
                f"| {row['done']} | {', '.join(running) or 'none'} |"
            )
        print()
    print(
        f"{len(slow)} seconds had an operation slower than {over:g} ms; "
        f"{inside} of them while a checkpoint ran.\n"
    )


def main(arguments):
    over = 100.0
    if "--over" in arguments:
        at = arguments.index("--over")
        over = float(arguments[at + 1])
        del arguments[at : at + 2]
    if len(arguments) != 1:
        sys.exit(__doc__)
    directory = pathlib.Path(arguments[0])
    timelines = sorted(directory.glob("*.timeline.csv"))
    if not timelines:
        sys.exit(f"perf/stalls.py: no timeline in {directory}")
    for path in timelines:
        name = path.name.removesuffix(".timeline.csv")
        log = directory / f"{name}.database.log"
        scenario(name, timeline(path), checkpoints(log) if log.exists() else [], over)


if __name__ == "__main__":
    main(sys.argv[1:])
