#!/usr/bin/env bash
# Runs a profile against a target several times, every scenario on a target started anew
# with empty storage, and summarizes the runs.
#
#   perf/run.sh <axonserver|lamport> [profile] [runs]
#
#   perf/run.sh axonserver             three runs of the baseline profile
#   perf/run.sh lamport baseline 5   five runs
#
# Run it from the repository root, with the load generator built
# (cargo build --release -p lamport-loadtest) and, for Lamport, the image under test built
# (docker build -f docker/Dockerfile --target server -t lamport:server .).
#
# What it takes from the environment:
#
#   PERF_DOCKER           how to call Docker (default: docker), such as "sudo docker"
#   PERF_LOADTEST         the load generator (default: target/release/lamport-loadtest)
#   PERF_LOADTEST_CPUSET  cores the load generator runs on (default: 4-7)
#   PERF_QUIET_LOAD       highest one-minute load average to start a run at (default: 1.0)
#   PERF_OUT              where reports go (default: perf/baselines)
#   PERF_ONLY             run only the scenarios whose name contains this text
#   PERF_COMPOSE_EXTRA    more compose files, separated by spaces, laid over the target's, such
#                         as perf/compose.shared.yaml
#   PERF_TARGET_SLICE     the systemd slice the target's containers share a budget in, as
#                         perf/compose.shared.yaml places them: its limits go into the report,
#                         its CPU time is measured as "shared", and a run fails if a container
#                         is not in it
#
# and the PERF_* variables of the compose files, which say what the target is given.
set -euo pipefail

target=${1:?usage: perf/run.sh <axonserver|lamport> [profile] [runs]}
profile=${2:-baseline}
runs=${3:-3}

read -r -a docker <<<"${PERF_DOCKER:-docker}"
loadtest=${PERF_LOADTEST:-target/release/lamport-loadtest}
loadtest_cpuset=${PERF_LOADTEST_CPUSET:-4-7}
quiet_load=${PERF_QUIET_LOAD:-1.0}
out=${PERF_OUT:-perf/baselines}

# The PERF_* variables reach the compose files through a file, not through the environment,
# because Docker may be called in a way that does not pass the environment on (sudo).
settings=$(mktemp)
env | grep '^PERF_' >"$settings" || true
compose=("${docker[@]}" compose --env-file "$settings" -f perf/compose.yaml -f "perf/compose.$target.yaml")
for extra in ${PERF_COMPOSE_EXTRA:-}; do
  compose+=(-f "$extra")
done
slice=${PERF_TARGET_SLICE:-}
for file in "perf/compose.$target.yaml" "perf/targets/$target.toml" "perf/profiles/$profile.toml" "$loadtest"; do
  [[ -e $file ]] || { echo "perf/run.sh: $file does not exist" >&2; exit 2; }
done

# The services of the target, which are started anew for every scenario; monitoring stays.
target_services=$("${compose[@]}" config --services | grep -v -x -e prometheus -e grafana | tr '\n' ' ')
# The Docker volumes the target keeps its data in, which go with it; Prometheus's history stays.
data_volumes=$("${compose[@]}" config --volumes | grep -v -x prometheus-data | sed 's/^/perf_/' | tr '\n' ' ' || true)

# Starts the target's services anew with empty storage, for the load generator to run
# before every scenario.
quoted() { printf '%q ' "$@"; }
restart_target="$(quoted "${compose[@]}") rm --force --stop --volumes $target_services >/dev/null 2>&1; \
$(quoted "${docker[@]}") volume rm --force $data_volumes >/dev/null 2>&1; \
$(quoted "${compose[@]}") up --detach --quiet-pull $target_services >/dev/null 2>&1"

# Removes the target with everything it stored, and leaves Prometheus's history alone.
remove_target() {
  "${compose[@]}" rm --force --stop --volumes target >/dev/null 2>&1 || true
  "${compose[@]}" down >/dev/null 2>&1 || true
  [[ -z $data_volumes ]] || "${docker[@]}" volume rm --force $data_volumes >/dev/null 2>&1 || true
}
trap 'remove_target; rm -f "$settings"' EXIT

# The one-minute load average of the machine: from /proc on Linux, from sysctl on macOS.
load_average() {
  if [[ -r /proc/loadavg ]]; then
    read -r load _ </proc/loadavg
  else
    load=$(sysctl -n vm.loadavg | awk '{ print $2 }')
  fi
  echo "$load"
}

# A run on a busy machine measures the machine. Waits for it to be quiet, for a while.
wait_until_quiet() {
  local load
  for _ in $(seq 1 60); do
    load=$(load_average)
    if awk -v now="$load" -v limit="$quiet_load" 'BEGIN { exit !(now <= limit) }'; then
      return 0
    fi
    echo "   waiting for the machine to be quiet (load $load, limit $quiet_load)"
    sleep 10
  done
  echo "perf/run.sh: the machine stayed busy (load $load); stop what else runs on it, or raise PERF_QUIET_LOAD" >&2
  exit 1
}

# Starts the stack, a few times over if Docker fails, and says why it did.
start_target() {
  local output
  for attempt in 1 2 3; do
    if output=$("${compose[@]}" up --detach --quiet-pull 2>&1); then
      return 0
    fi
    echo "perf/run.sh: starting the stack failed (attempt $attempt of 3):" >&2
    echo "$output" >&2
    remove_target
    sleep 10
  done
  exit 1
}

# The target's health endpoint, as its target file names it.
http=$(sed -n 's/^http = "\(.*\)"$/\1/p' "perf/targets/$target.toml")
health=$(sed -n 's/^health = "\(.*\)"$/\1/p' "perf/targets/$target.toml")

wait_until_up() {
  for _ in $(seq 1 120); do
    if curl --silent --fail --output /dev/null "$http$health"; then
      return 0
    fi
    sleep 1
  done
  echo "perf/run.sh: the target did not come up" >&2
  exit 1
}

# The PERF_* settings that say what the stack is given, or "defaults" if there are none.
stack_settings() {
  local given
  given=$(grep -v -e '^PERF_DOCKER=' -e '^PERF_LOADTEST=' -e '^PERF_OUT=' -e '^PERF_ONLY=' "$settings" | sort | paste -sd ' ' - || true)
  echo "${given:-defaults}"
}

# What a container runs and what it was given, for the report.
describe() {
  local container=$1 image id cpuset nano_cpus memory
  read -r image id cpuset nano_cpus memory < <("${docker[@]}" inspect --format \
    '{{.Config.Image}} {{slice .Image 7 19}} {{.HostConfig.CpusetCpus}} {{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}' \
    "$container")
  echo "$image ($id), pinned to CPUs $cpuset, limited to $((nano_cpus / 1000000000)) CPUs and $((memory / 1048576)) MiB"
}

# The shell command that prints how much CPU time a container has used, as the kernel counts it.
# It reads the container's control group from the host, found through the container's first
# process each time, as the container is started anew for every scenario. An image may have no
# cat of its own. Where the host has no such files (Docker in a virtual machine), it asks the
# container.
cpu_stat() {
  local docker_command
  docker_command=$(quoted "${docker[@]}")
  printf '%s' "pid=\$(${docker_command}inspect --format '{{.State.Pid}}' $1) && " \
    "group=\$(cut -d: -f3 \"/proc/\$pid/cgroup\" 2>/dev/null) && [ -n \"\$group\" ] && [ \"\$group\" != / ] && " \
    "cat \"/sys/fs/cgroup\$group/cpu.stat\" || ${docker_command}exec $1 cat /sys/fs/cgroup/cpu.stat"
}

# Has the CPU use of a container measured, under the name given to it. Fails now if it cannot
# be read, rather than leave it out of every report of the run.
measure_cpu() {
  local name=$1 container=$2
  if ! sh -c "$(cpu_stat "$container")" | grep '^usage_usec ' >/dev/null; then
    echo "perf/run.sh: cannot read the CPU time of $container (it takes control groups v2)" >&2
    exit 1
  fi
  containers+=(--container-cpu "$name=$(cpu_stat "$container")")
}

# Has the slice the target's containers share measured, after checking that they are in it.
measure_slice() {
  local container group cpus memory
  for container in "$@"; do
    group=$(cut -d: -f3 "/proc/$("${docker[@]}" inspect --format '{{.State.Pid}}' "$container")/cgroup")
    if [[ $group != /$slice/* ]]; then
      echo "perf/run.sh: $container runs in $group, not in $slice" >&2
      exit 1
    fi
  done
  cpus=$(cat "/sys/fs/cgroup/$slice/cpuset.cpus.effective")
  memory=$(cat "/sys/fs/cgroup/$slice/memory.max")
  [[ $memory == max ]] || memory="$((memory / 1048576)) MiB"
  labels+=(--label "Shared budget=$* in $slice: CPUs $cpus, memory $memory")
  containers+=(--container-cpu "shared=cat /sys/fs/cgroup/$slice/cpu.stat")
}

# How much memory the shared slice took at most, and how often it was held at its limit.
slice_memory() {
  local peak events
  peak=$(cat "/sys/fs/cgroup/$slice/memory.peak" 2>/dev/null || echo unknown)
  [[ $peak == unknown ]] || peak="$((peak / 1048576)) MiB"
  events=$(paste -sd ' ' "/sys/fs/cgroup/$slice/memory.events")
  echo "   $slice: memory at most $peak since it was made; events: $events"
}

commit=$(git rev-parse --short HEAD)
[[ -z $(git status --porcelain --untracked-files=no) ]] || commit="$commit with uncommitted changes"
engine=$("${docker[@]}" version --format '{{.Server.Version}}')
storage=$("${docker[@]}" info --format '{{.Driver}} on {{.DockerRootDir}}')

reports=()
for run in $(seq 1 "$runs"); do
  echo "== run $run of $runs: $target, $profile"
  remove_target
  wait_until_quiet
  start_target
  wait_until_up
  # Time for the target to finish starting; the load of starting it must not reach the run.
  sleep 15

  labels=(
    --label "Run=$run of $runs, every scenario on a target started anew with empty storage"
    --label "Harness=commit $commit"
    --label "Docker=engine $engine, storage $storage"
    --label "Target container=$(describe perf-target-1)"
    --label "Stack settings=$(stack_settings)"
  )
  containers=()
  after_scenario=()
  measure_cpu target perf-target-1
  if "${docker[@]}" inspect perf-database-1 >/dev/null 2>&1; then
    labels+=(--label "Database container=$(describe perf-database-1)")
    measure_cpu database perf-database-1
    # The database's log, which names every checkpoint, before the next scenario starts the
    # database anew: perf/stalls.py reads it with the scenario's timeline.
    after_scenario=(--after-scenario
      "$(quoted "${docker[@]}")logs perf-database-1 >\"\$PERF_SCENARIO_FILES.database.log\" 2>&1")
  fi
  if [[ -n $slice ]]; then
    measure_slice perf-target-1 perf-database-1
  fi

  log=$(mktemp)
  # Pinned where the system can pin a process (Linux). Elsewhere, as on macOS, it runs where
  # the system puts it, and its report gives its cores as unknown: such runs compare with
  # each other, not with runs on a machine that pins.
  pin=()
  if command -v taskset >/dev/null; then
    pin=(taskset --cpu-list "$loadtest_cpuset")
  fi
  ${pin[@]+"${pin[@]}"} "$loadtest" \
    --target "perf/targets/$target.toml" --profile "perf/profiles/$profile.toml" \
    --prometheus http://localhost:9090 --out "$out" ${PERF_ONLY:+--only "$PERF_ONLY"} \
    --before-scenario "$restart_target" ${after_scenario[@]+"${after_scenario[@]}"} --settle-seconds 15 \
    "${labels[@]}" "${containers[@]}" | tee "$log"
  reports+=("$(sed -n 's/^Report written to \(.*\)\.json and \.md$/\1.json/p' "$log")")
  [[ -z $slice ]] || slice_memory
  rm -f "$log"
done
remove_target
rm -f "$settings"
trap - EXIT

if ((${#reports[@]} > 1)); then
  summary="$out/$target-$profile-summary-$(date -u +%Y%m%d-%H%M%S).md"
  "$loadtest" --summarize "${reports[@]}" >"$summary"
  echo "Summary written to $summary"
fi
