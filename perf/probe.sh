#!/usr/bin/env bash
# Runs one scenario of a profile against an Lamport image and says where its time goes.
#
#   perf/probe.sh <image> <scenario> [profile]
#
# Runs the scenario once with perf/run.sh and, while it is measured, samples every second
# the CPU each container of the target uses (docker stats) and what PostgreSQL's sessions
# are waiting on (pg_stat_activity). Prints the scenario's report, the average CPU of each
# container, and the wait events counted over the samples. For finding a bottleneck, not
# for a baseline: one run, and the sampling costs a little.
set -euo pipefail

image=${1:?usage: perf/probe.sh <image> <scenario> [profile]}
scenario=${2:?usage: perf/probe.sh <image> <scenario> [profile]}
profile=${3:-baseline}
out=$(mktemp -d)
samples=$out/samples

sample() {
  # Until the run ends: CPU of the target's containers, and the sessions' wait events.
  while sleep 1; do
    sudo docker stats --no-stream --format '{{.Name}} {{.CPUPerc}}' perf-target-1 perf-database-1 2>/dev/null \
      | sed 's/%$//; s/^/cpu /' >>"$samples" || true
    sudo docker exec perf-database-1 psql -U lamport -d lamport -At -c \
      "SELECT 'wait ' || coalesce(wait_event_type, 'CPU') || ':' || coalesce(wait_event, '-') \
       FROM pg_stat_activity WHERE datname = 'lamport' AND state = 'active' AND pid <> pg_backend_pid()" \
      >>"$samples" 2>/dev/null || true
  done
}

sample &
sampler=$!
trap 'kill $sampler 2>/dev/null || true' EXIT
PERF_DOCKER="sudo docker" PERF_LAMPORT_IMAGE="$image" PERF_LAMPORT_DURABILITY=${PERF_LAMPORT_DURABILITY:-deferred} \
  PERF_ONLY="$scenario" PERF_OUT="$out" PERF_LOADTEST=${PERF_LOADTEST:-target/linux/release/lamport-loadtest} \
  perf/run.sh lamport "$profile" 1 | grep -E '^\s+(append|source|cycle|load|deliver|read-1000|full-pass) '
kill $sampler 2>/dev/null || true

echo "CPU (percent of one core, average while the target ran):"
awk '$1 == "cpu" && $3 + 0 > 5 { sum[$2] += $3; n[$2]++ } END { for (c in sum) printf "  %s %.0f\n", c, sum[c] / n[c] }' "$samples"
echo "PostgreSQL wait events (samples of active sessions):"
awk '$1 == "wait" { count[$2]++ } END { for (w in count) print "  " count[w], w }' "$samples" | sort -rn | head -12
rm -rf "$out"
