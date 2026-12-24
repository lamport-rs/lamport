#!/usr/bin/env bash
# Runs a profile against a target with the load generator in a container beside it, every
# scenario on a target started anew with empty storage. For a machine where the target runs
# in Docker's virtual machine (Docker Desktop): there a load generator on the host reaches the
# target through the machine's port forwarding and cannot be pinned, which perf/run.sh needs.
#
#   perf/micro.sh <axonserver|lamport> [profile] [runs]
#
#   perf/micro.sh lamport                 one run of the dcb-micro profile
#   PERF_LABEL=candidate perf/micro.sh lamport dcb-micro 3
#
# Run it from the repository root, with both images built:
#
#   docker build -f perf/loadtest/Dockerfile -t lamport-loadtest .
#   docker build -f docker/Dockerfile --target server -t lamport:server .
#
# Each scenario's report is written to <out>/<label>/run-<n>/<scenario>.json, with what 
# Lamport and its database say of themselves beside it; perf/micro.py sets labels side by side.
# Monitoring (Prometheus, Grafana) is not started.
#
# What it takes from the environment:
#
#   PERF_LABEL            what these runs are called (default: the target's name)
#   PERF_OUT              where reports go (default: perf/baselines/micro). Results of the
#                         axonserver target must stay out of the repository: give a folder
#                         outside it
#   PERF_ONLY             run only the scenarios whose name contains this text
#   PERF_LOADTEST_IMAGE   the load generator's image (default: lamport-loadtest)
#   PERF_LOADTEST_CPUSET  cores the load generator runs on (default: 4-7)
#   PERF_QUIET_LOAD       one-minute load average to wait for before a scenario (default: 2.0)
#   PERF_COMPOSE_EXTRA    more compose files, separated by spaces, laid over the target's, such
#                         as perf/compose.statements.yaml, which has PostgreSQL count its statements
#
# and the PERF_* variables of the compose files, which say what the target is given.
set -euo pipefail

target=${1:?usage: perf/micro.sh <axonserver|lamport> [profile] [runs]}
profile=${2:-dcb-micro}
runs=${3:-1}

label=${PERF_LABEL:-$target}
out=${PERF_OUT:-perf/baselines/micro}
image=${PERF_LOADTEST_IMAGE:-lamport-loadtest}
loadtest_cpuset=${PERF_LOADTEST_CPUSET:-4-7}
quiet_load=${PERF_QUIET_LOAD:-2.0}

for file in "perf/compose.$target.yaml" "perf/targets/$target.toml" "perf/profiles/$profile.toml"; do
  [[ -e $file ]] || { echo "perf/micro.sh: $file does not exist" >&2; exit 2; }
done
mkdir -p "$out/$label"
out=$(cd "$out/$label" && pwd)

settings=$(mktemp)
env | grep '^PERF_' >"$settings" || true
compose=(docker compose --env-file "$settings" -f perf/compose.yaml -f "perf/compose.$target.yaml")
for extra in ${PERF_COMPOSE_EXTRA:-}; do
  compose+=(-f "$extra")
done
has_database=false
"${compose[@]}" config --services | grep -q -x database && has_database=true

# Removes the target with everything it stored.
remove_target() {
  "${compose[@]}" rm --force --stop --volumes target database >/dev/null 2>&1 || true
  docker volume rm --force perf_database-data >/dev/null 2>&1 || true
}
trap 'remove_target; "${compose[@]}" down >/dev/null 2>&1 || true; rm -f "$settings"' EXIT

http=$(sed -n 's/^http = "\(.*\)"$/\1/p' "perf/targets/$target.toml")
health=$(sed -n 's/^health = "\(.*\)"$/\1/p' "perf/targets/$target.toml")

start_target() {
  remove_target
  "${compose[@]}" up --detach --quiet-pull target >/dev/null 2>&1
  for _ in $(seq 1 180); do
    curl --silent --fail --output /dev/null "$http$health" && return 0
    sleep 1
  done
  echo "perf/micro.sh: the target did not come up" >&2
  exit 1
}

# A run on a busy machine measures the machine. Waits a while for it to be quiet, then goes on.
load_average() {
  if [[ -r /proc/loadavg ]]; then cut -d' ' -f1 /proc/loadavg; else sysctl -n vm.loadavg | awk '{ print $2 }'; fi
}

wait_until_quiet() {
  local load
  for _ in $(seq 1 18); do
    load=$(load_average)
    awk -v now="$load" -v limit="$quiet_load" 'BEGIN { exit !(now <= limit) }' && return 0
    sleep 10
  done
  echo "   the machine stayed busy (load $load); running anyway"
}

describe() {
  docker inspect --format \
    '{{.Config.Image}} ({{slice .Image 7 19}}), CPUs {{.HostConfig.CpusetCpus}}, {{.HostConfig.Memory}} bytes' "$1"
}

# The command that prints the CPU time of a container, as the load generator's container sees it.
cpu_stat() { echo "cat /hostcg/docker/$(docker inspect --format '{{.Id}}' "$1")/cpu.stat"; }

# What Lamport says of itself, on its metrics port, which is not published to the host.
proxy_metrics() {
  docker run --rm --network perf_default --entrypoint bash "$image" -c \
    'exec 3<>/dev/tcp/target/9124; printf "GET /metrics HTTP/1.0\r\n\r\n" >&3; cat <&3' 2>/dev/null || true
}

database_statistics() {
  # The statements PostgreSQL counted, where it was started to count them.
  docker exec perf-database-1 psql -X -q -U lamport -d lamport \
    -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements" >/dev/null 2>&1 || true
  docker exec perf-database-1 psql -X -U lamport -d lamport -c \
    "SELECT xact_commit, tup_returned, tup_fetched, tup_inserted, blks_read, blks_hit FROM pg_stat_database WHERE datname = current_database()" \
    -c "SELECT relname, pg_size_pretty(pg_total_relation_size(oid)) AS size, reltuples::bigint AS rows FROM pg_class WHERE relname IN ('dcb_events', 'dcb_tags')" \
    -c "SELECT calls, round(total_plan_time::numeric, 1) AS plan_ms, round(total_exec_time::numeric, 1) AS exec_ms, round((mean_plan_time + mean_exec_time)::numeric, 3) AS mean_ms, rows, left(regexp_replace(query, '\s+', ' ', 'g'), 150) AS query FROM pg_stat_statements ORDER BY total_plan_time + total_exec_time DESC LIMIT 12" \
    2>&1 || true
}

commit=$(git rev-parse --short HEAD)
[[ -z $(git status --porcelain --untracked-files=no) ]] || commit="$commit with uncommitted changes"
scenarios=$(python3 -I -c '
import re, sys
names = re.findall(r"^name = \"(.*)\"$", open(sys.argv[1]).read(), re.M)[1:]
print("\n".join(name for name in names if sys.argv[2] in name))' "perf/profiles/$profile.toml" "${PERF_ONLY:-}")

for run in $(seq 1 "$runs"); do
  mkdir -p "$out/run-$run"
  for scenario in $scenarios; do
    [[ -f $out/run-$run/$scenario.json ]] && continue
    echo "== $label, run $run of $runs: $scenario"
    start_target
    wait_until_quiet
    sleep "${PERF_SETTLE_SECONDS:-10}"

    work=$(mktemp -d "$out/.work.XXXXXX")
    sed 's#http://localhost:#http://target:#g' "perf/targets/$target.toml" >"$work/target.toml"
    arguments=(
      --target /out/target.toml --profile "/perf/profiles/$profile.toml" --only "$scenario" --out /out
      --label "Run=$run of $runs, every scenario on a target started anew with empty storage"
      --label "Harness=commit $commit, perf/micro.sh"
      --label "Docker=engine $(docker version --format '{{.Server.Version}}'), $(docker info --format '{{.OperatingSystem}}')"
      --label "Target container=$(describe perf-target-1)"
      --label "Host load=$(load_average) (one-minute average when the scenario started)"
      --label "Stack settings=$(grep -v -e '^PERF_OUT=' -e '^PERF_ONLY=' -e '^PERF_LABEL=' "$settings" | sort | paste -sd ' ' - || true)"
      --container-cpu "target=$(cpu_stat perf-target-1)"
    )
    if $has_database; then
      arguments+=(--label "Database container=$(describe perf-database-1)" --container-cpu "database=$(cpu_stat perf-database-1)")
    fi
    docker run --rm --network perf_default --cpuset-cpus "$loadtest_cpuset" \
      -v "$PWD/perf:/perf:ro" -v "$work:/out" -v /sys/fs/cgroup:/hostcg:ro \
      "$image" "${arguments[@]}" | sed 's/^/   /'

    # The load generator runs every scenario whose name contains the one asked for; only that
    # one is kept.
    python3 -I - "$work" "$scenario" "$out/run-$run/$scenario.json" <<'PY'
import glob, json, sys
work, name, kept = sys.argv[1:4]
report = json.load(open(glob.glob(f"{work}/*.json")[0]))
report["scenarios"] = [s for s in report["scenarios"] if s["scenario"]["name"] == name]
if not report["scenarios"]:
    sys.exit(f"perf/micro.sh: no report of {name}")
json.dump(report, open(kept, "w"), indent=2)
PY
    rm -rf "$work"
    if $has_database; then
      proxy_metrics >"$out/run-$run/$scenario.metrics.txt"
      database_statistics >"$out/run-$run/$scenario.database.txt"
    fi
  done
done
echo "Reports written to $out"
