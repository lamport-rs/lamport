#!/usr/bin/env bash
# Measures one commit of Lamport with a profile, several runs, and survives being cut short.
#
#   perf/campaign.sh start  <name> <git-ref> [runs] [profile]   run it detached, as a service
#   perf/campaign.sh run    <name> <git-ref> [runs] [profile]   run it here, in the foreground
#   perf/campaign.sh status <name>                              what is done, what is left
#   perf/campaign.sh stop   <name>                              stop the service
#
# A campaign measures what <git-ref> was when it started: it checks the commit out in a
# worktree of its own and builds the server image and the load generator from there, so
# the repository can change while it runs. Every scenario of every run is a run of
# perf/run.sh of its own, on a target started anew, and its report is kept as soon as it is
# written. A campaign that is stopped, crashes, or loses the machine picks up where it was
# when it is started again with the same name: what is done is not run again. A scenario
# that fails is tried again a few times and then left out, so that one broken scenario
# does not stop the others; `status` names it.
#
# When every scenario of every run has a report, the reports of each run are put together
# and summarized in perf/baselines/lamport-<profile>-summary-<name>.md.
#
# `start` runs the campaign as a transient systemd service that is restarted if it fails,
# so it does not depend on the shell that started it. Campaigns run one at a time: a
# second one waits for the first. Settings: PERF_LAMPORT_DURABILITY (default deferred, as
# the comparisons with Axon Server are made), PERF_SCENARIO_ATTEMPTS (default 4).
set -euo pipefail

repository=$(cd "$(dirname "$0")/.." && pwd)
command=${1:?usage: perf/campaign.sh <start|run|status|stop> <name> [git-ref] [runs] [profile]}
name=${2:?a campaign needs a name}
[[ $name =~ ^[A-Za-z0-9._-]+$ ]] || { echo "campaign names are letters, digits, '.', '_' and '-'" >&2; exit 2; }
state="$repository/perf/baselines/campaigns/$name"
unit="lamport-perf-$name"
lock=/tmp/lamport-perf-campaign.lock

log() { echo "$(date -u +%FT%TZ) $*"; }

status() {
  [[ -f $state/settings ]] || { echo "no campaign $name"; exit 1; }
  # shellcheck source=/dev/null
  source "$state/settings"
  echo "campaign $name: $ref ($commit), profile $profile, $runs runs"
  local done=0 total=0
  for run in $(seq 1 "$runs"); do
    for scenario in $(scenarios "$worktree/perf/profiles/$profile.toml"); do
      total=$((total + 1))
      if [[ -f $state/run-$run/$scenario.json ]]; then
        done=$((done + 1))
      elif [[ -f $state/run-$run/$scenario.failed ]]; then
        echo "  run $run, $scenario: left out after $(cat "$state/run-$run/$scenario.failed") failed attempts"
      fi
    done
  done
  echo "  $done of $total scenario runs done"
  [[ -f $state/summary.md ]] && echo "  summary: $state/summary.md"
  systemctl is-active --quiet "$unit" 2>/dev/null && echo "  running as $unit (journalctl -u $unit -f)"
  return 0
}

# The scenarios of a profile, in its order.
scenarios() {
  sed -n 's/^name = "\(.*\)"$/\1/p' "$1" | tail -n +2
}

case $command in
  status) status; exit 0 ;;
  stop) sudo systemctl stop "$unit"; exit 0 ;;
  start)
    ref=${3:?start needs a git ref}
    # Resolved now: a later commit on the branch is not what this campaign measures.
    commit=$(git -C "$repository" rev-parse --verify "$ref^{commit}")
    sudo systemctl reset-failed "$unit" >/dev/null 2>&1 || true
    sudo systemd-run --unit="$unit" --uid="$(id -u)" --gid="$(id -g)" \
      --property=Restart=on-failure --property=RestartSec=60 \
      --property=StartLimitIntervalSec=0 \
      --setenv=HOME="$HOME" --setenv=PATH="$PATH" \
      --setenv=PERF_LAMPORT_DURABILITY="${PERF_LAMPORT_DURABILITY:-deferred}" \
      --setenv=PERF_SCENARIO_ATTEMPTS="${PERF_SCENARIO_ATTEMPTS:-4}" \
      "$repository/perf/campaign.sh" run "$name" "$commit" "${4:-3}" "${5:-baseline}"
    echo "started $unit; follow it with: journalctl -u $unit -f; check it with: perf/campaign.sh status $name"
    exit 0
    ;;
  run) ;;
  *) echo "unknown command $command" >&2; exit 2 ;;
esac

ref=${3:?run needs a git ref}
runs=${4:-3}
profile=${5:-baseline}
attempts=${PERF_SCENARIO_ATTEMPTS:-4}
mkdir -p "$state"

# One campaign at a time: both would use the same ports and cores.
exec 9>"$lock"
if ! flock --nonblock 9; then
  log "another campaign is running; waiting for it"
  flock 9
fi

if [[ -f $state/settings ]]; then
  # shellcheck source=/dev/null
  source "$state/settings"
  log "resuming campaign $name: $commit, profile $profile, $runs runs"
else
  commit=$(git -C "$repository" rev-parse --verify "$ref^{commit}")
  worktree="$HOME/lamport-campaigns/$name"
  cat >"$state/settings" <<EOF
ref=$ref
commit=$commit
runs=$runs
profile=$profile
worktree=$worktree
image=lamport:campaign-$name
EOF
  # shellcheck source=/dev/null
  source "$state/settings"
  log "new campaign $name: $commit, profile $profile, $runs runs"
fi

# ---- What is measured, built once -------------------------------------------------------

if [[ ! -d $worktree ]]; then
  git -C "$repository" worktree add --detach "$worktree" "$commit" >/dev/null
fi
[[ $(git -C "$worktree" rev-parse HEAD) == "$commit" ]] || git -C "$worktree" checkout --quiet --detach "$commit"

if [[ ! -f $state/image.done ]]; then
  log "building the server image $image"
  sudo docker build --quiet -f "$worktree/docker/Dockerfile" --target server -t "$image" "$worktree" >/dev/null
  sudo docker image inspect --format '{{.Id}}' "$image" >"$state/image.done"
fi

loadtest="$worktree/target/linux/release/lamport-loadtest"
if [[ ! -f $state/loadtest.done ]]; then
  log "building the load generator"
  sudo docker run --rm -v "$worktree:$worktree" -w "$worktree" \
    -v "$HOME/.cargo/registry:/usr/local/cargo/registry" \
    -e CARGO_TARGET_DIR="$worktree/target/linux" \
    rust:1.99-bookworm cargo build --quiet --release -p lamport-loadtest
  touch "$state/loadtest.done"
fi

# ---- The runs, one scenario at a time ---------------------------------------------------

export PERF_DOCKER="sudo docker" PERF_LOADTEST="$loadtest" PERF_LAMPORT_IMAGE="$image"
export PERF_LAMPORT_DURABILITY=${PERF_LAMPORT_DURABILITY:-deferred}

for run in $(seq 1 "$runs"); do
  mkdir -p "$state/run-$run"
  for scenario in $(scenarios "$worktree/perf/profiles/$profile.toml"); do
    kept="$state/run-$run/$scenario.json"
    [[ -f $kept || -f $state/run-$run/$scenario.failed ]] && continue
    for attempt in $(seq 1 "$attempts"); do
      log "run $run of $runs, $scenario, attempt $attempt of $attempts"
      out=$(mktemp -d)
      if (cd "$worktree" && PERF_ONLY="$scenario" PERF_OUT="$out" perf/run.sh lamport "$profile" 1); then
        report=$(ls "$out"/*.json 2>/dev/null | head -1)
        # The load generator runs every scenario whose name contains the one asked for;
        # only that one is kept.
        if [[ -n $report ]] && python3 -I - "$report" "$scenario" "$kept.partial" <<'PY'
import json, sys
report, name, target = sys.argv[1:4]
run = json.load(open(report))
run["scenarios"] = [s for s in run["scenarios"] if s["scenario"]["name"] == name]
if not run["scenarios"]:
    sys.exit(1)
json.dump(run, open(target, "w"), indent=2)
PY
        then
          mv "$kept.partial" "$kept"
          # The scenario's timeline and its database's log, for perf/stalls.py.
          cp "$out"/*/"$scenario".* "$state/run-$run/" 2>/dev/null || true
          rm -rf "$out"
          break
        fi
      fi
      rm -rf "$out"
      log "run $run, $scenario failed; trying again in a minute"
      sleep 60
      if ((attempt == attempts)); then
        echo "$attempts" >"$state/run-$run/$scenario.failed"
        log "run $run, $scenario left out"
      fi
    done
  done
done

# ---- The summary ------------------------------------------------------------------------

merged=()
for run in $(seq 1 "$runs"); do
  python3 -I - "$state/run-$run" "$worktree/perf/profiles/$profile.toml" "$state/run-$run.json" <<'PY'
import json, re, sys
directory, profile, target = sys.argv[1:4]
names = re.findall(r'^name = "(.*)"$', open(profile).read(), re.M)[1:]
reports = []
for name in names:
    try:
        reports.append(json.load(open(f"{directory}/{name}.json")))
    except FileNotFoundError:
        pass
if not reports:
    sys.exit(0)
run = reports[0]
run["scenarios"] = [scenario for report in reports for scenario in report["scenarios"]]
json.dump(run, open(target, "w"), indent=2)
PY
  [[ -f $state/run-$run.json ]] && merged+=("$state/run-$run.json")
done
if ((${#merged[@]} > 0)); then
  "$loadtest" --summarize "${merged[@]}" >"$state/summary.md"
  cp "$state/summary.md" "$repository/perf/baselines/lamport-$profile-summary-$name.md"
  log "summary written to perf/baselines/lamport-$profile-summary-$name.md"
fi
status
