#!/usr/bin/env bash
# Interactive menu for the TraceLake demo: type a number instead of the long commands.
# Usage: make menu   (or: bash scripts/demo.sh)
#
# Every option prints the command it runs before running it. The Spark steps reuse the make
# targets (bronze, catchup, loop), which already wait for the Ivy cache and the first Bronze
# file. Nothing here removes a volume, and the only option that deletes data (10) asks first.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd "$ROOT"

# ------------------------------------------------------------------ settings
DOCKER_CONTEXT_NAME="${DOCKER_CONTEXT_NAME:-desktop-linux}"
DEFAULT_K6_DURATION="${DEFAULT_K6_DURATION:-120m}"
HEALTH_TIMEOUT="${HEALTH_TIMEOUT:-300}"          # option 2: wait for healthy containers
BRONZE_SETTLE="${BRONZE_SETTLE:-30}"              # option 4: Bronze writes every 30 s
FAULT_WATCH_TIMEOUT="${FAULT_WATCH_TIMEOUT:-360}" # option 7: wait for the detection
FAULT_WATCH_EVERY=30
# predict_red_metrics uses 5 lags and needs 20 training rows per service, so a service needs
# about 25 minutes of Gold rows before it gets a forecast.
PREDICT_MIN_ROWS="${PREDICT_MIN_ROWS:-25}"
GOLD_WAIT_TIMEOUT="${GOLD_WAIT_TIMEOUT:-2700}"    # option 12: wait for PREDICT_MIN_ROWS
# Option 9 stops k6 before starting Airflow when the host has less memory available (MB).
AIRFLOW_MIN_AVAILABLE_MB="${AIRFLOW_MIN_AVAILABLE_MB:-1536}"
AIRFLOW_SERVICES=(airflow-postgres airflow-scheduler airflow-webserver)
LOOP_LOG=/tmp/pipeline_loop.log
LOOP_CHECK_DELAY="${LOOP_CHECK_DELAY:-10}"        # after make loop: seconds before checking it still runs
INCIDENTS=loadgen/chaos/incidents.csv
DC=(docker compose --profile demo)

# ------------------------------------------------------------------ output
if [ -t 1 ]; then
  BOLD=$'\e[1m' DIM=$'\e[2m' RED=$'\e[31m' GREEN=$'\e[32m' YELLOW=$'\e[33m' CYAN=$'\e[36m' RESET=$'\e[0m'
else
  BOLD='' DIM='' RED='' GREEN='' YELLOW='' CYAN='' RESET=''
fi

title() { printf '\n%s== %s ==%s\n' "$BOLD" "$*" "$RESET"; }
info() { printf '%s\n' "$*"; }
ok() { printf '%sOK%s %s\n' "$GREEN" "$RESET" "$*"; }
warn() { printf '%sWARNING%s %s\n' "$YELLOW" "$RESET" "$*" >&2; }
fail() {
  printf '%sERROR%s %s\n' "$RED" "$RESET" "$*" >&2
  return 1
}
show() { printf '%s+ %s%s\n' "$CYAN" "$*" "$RESET"; }

# Prints the command, then runs it.
run() {
  show "$*"
  "$@"
}

confirm() {
  local answer
  read -r -p "$1 [y/N] " answer || return 1
  [[ "$answer" =~ ^[Yy]([Ee][Ss])?$ ]]
}

now_utc() { date -u +%Y-%m-%dT%H:%M:%SZ; }

# Memory the host can still give, in MB (the "available" column of free).
host_available_mb() {
  free -m | awk '/^Mem:/ {print $7}'
}

# ------------------------------------------------------------------ helpers
# Value of TRACELAKE_LOOP_LOCK that compose gives each service, one "service value" per line.
compose_loop_lock() {
  docker compose --profile core --profile full --profile demo config --format json 2>/dev/null |
    python3 -c '
import json, sys
try:
    services = json.load(sys.stdin).get("services", {})
except ValueError:
    services = {}
for name in sys.argv[1:]:
    env = (services.get(name) or {}).get("environment") or {}
    print(name, env.get("TRACELAKE_LOOP_LOCK") or "-")
' spark-master airflow-scheduler
}

project_name() {
  "${DC[@]}" config 2>/dev/null | sed -n 's/^name: *//p' | head -n 1
}

service_running() {
  "${DC[@]}" ps --status running --services 2>/dev/null | grep -qx "$1"
}

airflow_running() {
  local s
  for s in "${AIRFLOW_SERVICES[@]}"; do
    if service_running "$s"; then
      return 0
    fi
  done
  return 1
}

loop_running() {
  "${DC[@]}" exec -T spark-master bash /opt/tracelake/spark/guard.sh running pipeline_loop
}

# Explains a pipeline_loop that could not start. submit.sh runs it under an exclusive flock -n on
# TRACELAKE_LOOP_LOCK and the Airflow Spark jobs under a shared one, so the loop exits at once,
# with an empty log, while an Airflow job runs. guard.sh lock names the holders it can see in its
# own container, so ask spark-master and, when Airflow runs, airflow-scheduler.
# Pass "silent" when the loop printed nothing, as when its flock -n gave up.
explain_loop_lock() {
  local state airflow_jobs="" local_jobs="" silent="${1:-}"
  state="$("${DC[@]}" exec -T spark-master bash /opt/tracelake/spark/guard.sh lock 2>/dev/null || true)"
  case "${state%%$'\n'*}" in
    unset)
      info "TRACELAKE_LOOP_LOCK is not set in spark-master: the exit is not caused by the loop lock"
      ;;
    free)
      if [ "$silent" = silent ]; then
        info "the loop lock is free now: the job that held it has ended, run option 4 again"
      else
        info "the loop lock is free, so the lock did not stop pipeline_loop: read the output above"
      fi
      ;;
    held)
      local_jobs="$(sed -n '2,$p' <<< "$state" | tr '\n' ' ')"
      if airflow_running; then
        airflow_jobs="$("${DC[@]}" exec -T airflow-scheduler bash /opt/tracelake/spark/guard.sh lock 2>/dev/null |
          sed -n '2,$p' | tr '\n' ' ' || true)"
      fi
      if [ -n "$airflow_jobs" ]; then
        fail "the loop lock is held by an Airflow job: ${airflow_jobs% }. pipeline_loop needs the lock alone: wait for that DAG run to end (Airflow UI), then run option 4 again" || true
      elif [ -n "$local_jobs" ]; then
        fail "the loop lock is held by a job started in spark-master: ${local_jobs% }. Wait for it to end, then run option 4 again" || true
      else
        fail "the loop lock is held, but no holder is visible in spark-master or airflow-scheduler" || true
      fi
      ;;
    *)
      warn "could not read the loop lock state in spark-master"
      ;;
  esac
  return 0
}

# make loop starts pipeline_loop in the background and returns at once, so a loop that exits
# right away (loop lock taken, bad argument) goes unnoticed. Check it still runs a little later.
start_loop() {
  local log
  run make loop || {
    fail "make loop failed: start it again with option 4 or make loop"
    return 1
  }
  info "checking in ${LOOP_CHECK_DELAY} s that pipeline_loop still runs"
  sleep "$LOOP_CHECK_DELAY"
  if loop_running; then
    ok "pipeline_loop runs"
    return 0
  fi
  fail "pipeline_loop exited within ${LOOP_CHECK_DELAY} s. Last 15 lines of $LOOP_LOG in spark-master:" || true
  log="$("${DC[@]}" exec -T spark-master tail -n 15 "$LOOP_LOG" 2>&1 || true)"
  if [ -n "$log" ]; then
    printf '%s%s%s\n' "$RED" "$log" "$RESET" >&2
    explain_loop_lock
  else
    printf '%s%s%s\n' "$RED" "(empty: submit.sh exits without a message when the loop lock is taken)" "$RESET" >&2
    explain_loop_lock silent
  fi
  return 1
}

stop_loop() {
  # The Spark image has no pkill: guard.sh stop does the same through /proc.
  run "${DC[@]}" exec -T spark-master bash /opt/tracelake/spark/guard.sh stop pipeline_loop 60
}

trino() {
  "${DC[@]}" exec -T trino trino --output-format TSV --execute "$1"
}

# "service<TAB>rows" for every service in Gold RED metrics.
gold_rows_per_service() {
  trino "SELECT service, count(*) FROM hudi.gold.red_metrics GROUP BY service ORDER BY service"
}

# Prints the smallest row count over the services, 0 when the table is empty or unreadable.
gold_min_rows() {
  local rows
  rows="$(gold_rows_per_service 2>/dev/null || true)"
  if [ -z "$rows" ]; then
    echo 0
    return
  fi
  awk -F'\t' 'NR == 1 || $2 + 0 < min {min = $2 + 0} END {print min + 0}' <<< "$rows"
}

last_detection() {
  "${DC[@]}" exec -T spark-master bash -c "grep root_cause $LOOP_LOG 2>/dev/null | tail -n 1" || true
}

# Prints one detection line (JSON) in a readable form.
print_detection() {
  python3 -c '
import json, sys
line = sys.stdin.read().strip()
if not line:
    print("no detection yet")
    sys.exit(0)
try:
    d = json.loads(line)
except ValueError:
    print(line[:500])
    sys.exit(0)
print("window      %s .. %s" % (d.get("window_start"), d.get("window_end")))
print("root cause  %s" % (d.get("root_cause") or "none"))
print("alerts      %s" % d.get("alerts_published", 0))
candidates = d.get("candidates") or []
if not candidates:
    print("candidates  none")
for i, c in enumerate(candidates, 1):
    rest = {k: v for k, v in c.items() if k not in ("caller", "callee")}
    parts = ", ".join(f"{k}={round(v, 1) if isinstance(v, float) else v}" for k, v in rest.items())
    print("candidate %d  %s -> %s: %s" % (i, c.get("caller"), c.get("callee"), parts))
'
}

# Exit 0 when the detection line has a window_start later than $1 (UTC ISO time).
detection_after() {
  python3 -c '
import json, sys
from datetime import datetime
since = datetime.fromisoformat(sys.argv[1].replace("Z", "+00:00"))
try:
    d = json.loads(sys.stdin.read())
    start = datetime.fromisoformat(str(d["window_start"]).replace("Z", "+00:00"))
except (ValueError, KeyError, TypeError):
    sys.exit(1)
if start.tzinfo is None:
    from datetime import timezone
    start = start.replace(tzinfo=timezone.utc)
sys.exit(0 if start > since else 1)
' "$1"
}

# Waits until every long-running service is running and healthy (or has no health check).
wait_healthy() {
  local timeout="$1" deadline services state pending
  deadline=$((SECONDS + timeout))
  services="$("${DC[@]}" ps --services 2>/dev/null | grep -v -- '-init$' | grep -vx k6 || true)"
  [ -n "$services" ] || fail "no container is running" || return 1
  show "${DC[*]} ps   (every 10 s, up to ${timeout} s)"
  while true; do
    state="$("${DC[@]}" ps --format '{{.Service}} {{.State}} {{.Health}}' 2>/dev/null || true)"
    pending="$(awk -v want="$(tr '\n' ' ' <<< "$services")" '
      BEGIN {n = split(want, w, " "); for (i = 1; i <= n; i++) need[w[i]] = 1}
      ($1 in need) {seen[$1] = 1; if ($2 != "running" || ($3 != "" && $3 != "healthy")) print $1 "(" $2 " " $3 ")"}
      END {for (s in need) if (!(s in seen)) print s "(missing)"}' <<< "$state" | tr '\n' ' ')"
    if [ -z "$pending" ]; then
      ok "all $(wc -w <<< "$services") long-running containers are healthy"
      return 0
    fi
    if [ "$SECONDS" -ge "$deadline" ]; then
      fail "not healthy after ${timeout} s: $pending (make logs s=<service> shows why)"
      return 1
    fi
    info "${DIM}waiting: $pending${RESET}"
    sleep 10
  done
}

# Runs predict_red_metrics with the loop stopped, then restarts the loop even on failure.
run_prediction() {
  local min rc=0
  min="$(gold_min_rows)"
  if [ "$min" -lt "$PREDICT_MIN_ROWS" ]; then
    fail "the service with the least history has $min Gold rows, the prediction needs $PREDICT_MIN_ROWS: wait about $((PREDICT_MIN_ROWS - min)) more minutes (one row per minute)"
    return 1
  fi
  ok "every service has at least $PREDICT_MIN_ROWS Gold rows (smallest: $min)"
  if loop_running; then
    info "pipeline_loop holds the second worker core: stopping it for the prediction"
    stop_loop
  fi
  run "${DC[@]}" exec -T spark-master bash /opt/tracelake/spark/submit.sh predict_red_metrics || rc=$?
  info "restarting pipeline_loop"
  start_loop || warn "pipeline_loop is not running after the prediction: start it with option 4"
  if [ "$rc" -ne 0 ]; then
    fail "predict_red_metrics failed (exit code $rc)"
    return 1
  fi
  ok "prediction written to s3a://gold/red_predictions"
  show "trino: SELECT * FROM hudi.gold.red_predictions LIMIT 10"
  trino "SELECT * FROM hudi.gold.red_predictions LIMIT 10" || warn "hudi.gold.red_predictions is not readable in Trino yet"
}

# ------------------------------------------------------------------ menu options
opt_preflight() {
  title "1. Preflight"
  local current dirs
  current="$(docker context show 2>/dev/null || true)"
  if [ "$current" != "$DOCKER_CONTEXT_NAME" ]; then
    if docker context inspect "$DOCKER_CONTEXT_NAME" >/dev/null 2>&1; then
      run docker context use "$DOCKER_CONTEXT_NAME"
    else
      warn "docker context is '$current' and there is no '$DOCKER_CONTEXT_NAME' context: keeping '$current'"
    fi
  fi
  ok "docker context: $(docker context show)"

  show "docker info   (timeout 20 s)"
  timeout 20 docker info >/dev/null 2>&1 || fail "Docker is not reachable: start Docker Desktop and retry" || return 1
  ok "Docker is reachable"

  [ -f "$ROOT/Makefile" ] && [ -f "$ROOT/docker-compose.yml" ] || fail "$ROOT is not the TraceLake repo root" || return 1
  ok "repo root: $ROOT"
  [ -f "$ROOT/.env" ] || warn ".env is missing: make demo-lite creates it from .env.example"

  local project
  project="$(project_name)"
  [ -n "$project" ] || fail "docker compose config failed: check .env and docker-compose.yml" || return 1
  ok "compose project: $project"
  dirs="$(docker ps -a --filter "label=com.docker.compose.project=$project" \
    --format '{{.Label "com.docker.compose.project.working_dir"}}' | sort -u | grep -vx "$ROOT" || true)"
  if [ -n "$dirs" ]; then
    warn "containers of project '$project' were created from another folder: $(tr '\n' ' ' <<< "$dirs")"
    warn "they share names and volumes with this repo: stop them there, or set COMPOSE_PROJECT_NAME"
  else
    ok "no container of '$project' comes from another folder"
  fi

  # submit.sh runs pipeline_loop under an exclusive lock on this directory and the Airflow
  # Spark jobs under a shared one, so the two never take the worker cores at the same time.
  local service value live
  while read -r service value; do
    if [ "$value" = "-" ]; then
      warn "TRACELAKE_LOOP_LOCK is not set for $service in docker-compose.yml: Airflow Spark jobs and make loop are not coordinated"
    else
      ok "TRACELAKE_LOOP_LOCK=$value for $service (docker-compose.yml)"
    fi
  done < <(compose_loop_lock)
  if service_running spark-master; then
    live="$("${DC[@]}" exec -T spark-master printenv TRACELAKE_LOOP_LOCK 2>/dev/null || true)"
    if [ -n "$live" ]; then
      ok "TRACELAKE_LOOP_LOCK=$live in the running spark-master"
    else
      warn "TRACELAKE_LOOP_LOCK is not set in the running spark-master: it was created before the lock existed, recreate it with option 2"
    fi
  else
    info "spark-master is not running: the live TRACELAKE_LOOP_LOCK is checked once it runs"
  fi
}

opt_start_stack() {
  title "2. Start the stack"
  info "make demo-lite leaves out Kafka UI and Airflow: start them with options 14 and 9 when you show them"
  run make demo-lite K6_DURATION="$DEFAULT_K6_DURATION"
  wait_healthy "$HEALTH_TIMEOUT"
}

opt_traffic() {
  title "3. Start traffic"
  local duration="${1:-}"
  if [ -z "$duration" ]; then
    read -r -p "k6 duration [$DEFAULT_K6_DURATION]: " duration || true
    duration="${duration:-$DEFAULT_K6_DURATION}"
  fi
  [[ "$duration" =~ ^[0-9]+[smh]$ ]] || fail "duration must look like 90s, 30m or 2h, got '$duration'" || return 1
  run env K6_DURATION="$duration" "${DC[@]}" up -d --no-deps --force-recreate k6
  ok "k6 runs for $duration"
}

opt_spark() {
  title "4. Start Spark"
  run make bronze || fail "make bronze failed: read docker compose exec spark-master tail -n 50 /tmp/bronze_ingest.log" || return 1
  if loop_running; then
    ok "pipeline_loop already runs: nothing more to start"
    return 0
  fi
  info "waiting ${BRONZE_SETTLE} s for the first Bronze file"
  sleep "$BRONZE_SETTLE"
  if ! run make catchup; then
    fail "make catchup failed (no Bronze file yet? is k6 running?)" || true
    explain_loop_lock
    return 1
  fi
  start_loop || return 1
  ok "Bronze and pipeline_loop run; first results in about 2 minutes (option 5)"
}

opt_status() {
  title "5. Status"
  show "spark-master: grep root_cause $LOOP_LOG | tail -n 1"
  last_detection | print_detection
  if loop_running; then ok "pipeline_loop runs"; else warn "pipeline_loop is not running"; fi
  printf '\n'
  show "trino: SELECT service, count(*) FROM hudi.gold.red_metrics GROUP BY service"
  local rows
  rows="$(gold_rows_per_service 2>/dev/null || true)"
  if [ -z "$rows" ]; then
    warn "hudi.gold.red_metrics has no row yet or Trino is not ready"
  else
    printf '%-14s %s\n' service rows
    awk -F'\t' '{printf "%-14s %s\n", $1, $2}' <<< "$rows"
  fi
}

opt_predict() {
  title "6. Run prediction"
  run_prediction
}

opt_fault() {
  title "7. Inject a fault"
  local choice fault start deadline line
  info "  1) F1  2 s latency on payments"
  info "  2) F2  30% of restaurants requests fail"
  info "  3) F5  control peak, no fault (runs about 3 minutes)"
  read -r -p "fault [1]: " choice || true
  case "${choice:-1}" in
    1 | F1 | f1) fault=F1 ;;
    2 | F2 | f2) fault=F2 ;;
    3 | F5 | f5) fault=F5 ;;
    *) fail "unknown choice: $choice" || return 1 ;;
  esac
  loop_running || warn "pipeline_loop is not running: nothing will detect the fault (option 4)"
  start="$(now_utc)"
  info "fault $fault starts at ${BOLD}$start${RESET}"
  if [ "$fault" = F5 ]; then
    run make control || return 1
  else
    run make chaos FAULT="$fault" || return 1
  fi
  info "polling the detection every ${FAULT_WATCH_EVERY} s for up to $((FAULT_WATCH_TIMEOUT / 60)) min"
  deadline=$((SECONDS + FAULT_WATCH_TIMEOUT))
  while [ "$SECONDS" -lt "$deadline" ]; do
    line="$(last_detection)"
    if [ -n "$line" ] && detection_after "$start" <<< "$line"; then
      ok "first detection with a window after the fault start:"
      print_detection <<< "$line"
      [ "$fault" = F5 ] || info "clear the fault with option 8 (heal)"
      return 0
    fi
    info "${DIM}$(date -u +%T) no window after $start yet${RESET}"
    sleep "$FAULT_WATCH_EVERY"
  done
  fail "no detection after $start within $((FAULT_WATCH_TIMEOUT / 60)) min: check option 5 and docker compose exec spark-master tail -n 5 $LOOP_LOG"
}

opt_heal() {
  title "8. Heal"
  run make heal
  show "tail -n 5 $INCIDENTS"
  tail -n 5 "$INCIDENTS"
}

# make demo-checks unpauses and triggers data_quality and daily_performance_report. It refuses
# while pipeline_loop is stopped or Gold is not fresh: show why in yellow and keep the menu going.
run_demo_checks() {
  local out line
  show "make demo-checks"
  if out="$(make --no-print-directory demo-checks 2>&1)"; then
    [ -z "$out" ] || printf '%s\n' "$out"
    ok "data_quality and daily_performance_report triggered"
  else
    while IFS= read -r line; do
      case "$line" in
        make:\ \*\*\**|"") ;;
        *) warn "$line" ;;
      esac
    done <<< "$out"
    warn "the Airflow checks were not triggered: run option 9 again once the loop runs and Gold is fresh"
  fi
}

opt_airflow_grafana() {
  title "9. Airflow and Grafana"
  local avail
  if ! service_running grafana; then
    run "${DC[@]}" up -d --wait --no-deps --no-recreate grafana
  fi
  if airflow_running; then
    ok "Airflow already runs"
  else
    if service_running kafka-ui; then
      warn "Kafka UI also runs: stop it with option 15 if memory is short"
    fi
    avail="$(host_available_mb)"
    if [ "$avail" -lt "$AIRFLOW_MIN_AVAILABLE_MB" ]; then
      warn "host has ${avail} MB available, under ${AIRFLOW_MIN_AVAILABLE_MB} MB: stopping k6 before Airflow starts"
      if service_running k6; then
        run "${DC[@]}" stop k6
      fi
      info "restart traffic after the Airflow step with option 3"
    else
      ok "host has ${avail} MB available"
    fi
    run make airflow-on
  fi
  info "Airflow  http://localhost:8081  (AIRFLOW_ADMIN_USER / AIRFLOW_ADMIN_PASSWORD in .env)"
  info "Grafana  http://localhost:3000  (GRAFANA_ADMIN_USER / GRAFANA_ADMIN_PASSWORD in .env)"
  run_demo_checks
  warn "while pipeline_loop runs it holds the loop lock: hudi_maintenance and model training refuse to start until it is paused"
  if loop_running && confirm "Pause pipeline_loop now? (restart it later with option 4 or make loop)"; then
    stop_loop
  fi
  printf '%sREMINDER%s when the Airflow step is done, run option 16 (Airflow off) to free about 1.4 GB\n' "$YELLOW" "$RESET"
}

opt_kafka_ui_on() {
  title "14. Kafka UI on"
  if airflow_running; then
    warn "Airflow also runs: stop it with option 16 if memory is short"
  fi
  run "${DC[@]}" up -d --wait --no-deps --no-recreate kafka-ui
  info "Kafka UI  http://localhost:8085   (turn it off with option 15 after the Kafka steps)"
}

opt_kafka_ui_off() {
  title "15. Kafka UI off"
  run "${DC[@]}" stop kafka-ui
}

opt_airflow_off() {
  title "16. Airflow off"
  run make airflow-off
}

opt_reset_layout() {
  title "10. Fix \"timeline layout 2\""
  info "This deletes every object in the MinIO buckets silver and gold (Silver, Gold, models,"
  info "predictions, reports), then rebuilds the last 60 minutes from Bronze. Bronze is kept."
  confirm "Delete all data in the silver and gold buckets?" || {
    info "cancelled, nothing deleted"
    return 0
  }
  if loop_running; then
    stop_loop
  fi
  show "mc rm --recursive --force local/silver local/gold   (in the minio-init image)"
  # shellcheck disable=SC2016 # expanded by sh inside the container
  "${DC[@]}" run --rm --no-deps -T --entrypoint sh minio-init -c \
    'mc alias set local "$MINIO_ENDPOINT" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null &&
     for b in silver gold; do mc rm --recursive --force "local/$b" || true; mc mb --ignore-existing "local/$b"; done'
  run make catchup || fail "make catchup failed" || return 1
  if confirm "Restart pipeline_loop?"; then
    start_loop || return 1
  fi
}

opt_urls() {
  title "11. URLs"
  local urls=(
    "Kafka UI|http://localhost:8085"
    "Grafana|http://localhost:3000"
    "Airflow|http://localhost:8081"
    "Trino UI|http://localhost:8082"
    "MinIO console|http://localhost:9001"
    "Spark master|http://localhost:8080"
  )
  local entry
  for entry in "${urls[@]}"; do
    printf '  %-14s %s\n' "${entry%%|*}" "${entry#*|}"
  done
  if command -v xdg-open >/dev/null 2>&1; then
    for entry in "${urls[@]:0:3}"; do
      run xdg-open "${entry#*|}" >/dev/null 2>&1 || warn "xdg-open failed for ${entry#*|}"
    done
  else
    info "xdg-open not found: open the URLs by hand"
  fi
}

opt_full_auto() {
  title "12. Full auto"
  local begin=$SECONDS min deadline
  opt_preflight
  opt_start_stack
  opt_traffic "$DEFAULT_K6_DURATION"
  opt_spark
  title "Waiting for $PREDICT_MIN_ROWS Gold rows per service (up to $((GOLD_WAIT_TIMEOUT / 60)) min)"
  deadline=$((SECONDS + GOLD_WAIT_TIMEOUT))
  while true; do
    min="$(gold_min_rows)"
    info "$(date -u +%T) smallest service: $min / $PREDICT_MIN_ROWS rows"
    [ "$min" -ge "$PREDICT_MIN_ROWS" ] && break
    if [ "$SECONDS" -ge "$deadline" ]; then
      fail "Gold has only $min rows for the smallest service after $((GOLD_WAIT_TIMEOUT / 60)) min"
      return 1
    fi
    sleep 60
  done
  opt_predict
  title "Summary"
  ok "stack healthy, k6 for $DEFAULT_K6_DURATION, Bronze and pipeline_loop running, prediction done"
  opt_status
  info "total time: $(((SECONDS - begin) / 60)) min"
}

opt_stop() {
  title "13. Stop"
  info "make down stops every container and keeps the volumes (data and Spark package cache)."
  confirm "Stop the stack?" || {
    info "cancelled"
    return 0
  }
  run make down
}

# ------------------------------------------------------------------ main loop
menu() {
  printf '\n%sTraceLake demo%s  %s(project: %s)%s\n' "$BOLD" "$RESET" "$DIM" "$(project_name || true)" "$RESET"
  cat << 'EOF'
   1) Preflight          7) Inject a fault             13) Stop (make down, keeps volumes)
   2) Start the stack    8) Heal                       14) Kafka UI on
   3) Start traffic      9) Airflow and Grafana        15) Kafka UI off
   4) Start Spark       10) Fix "timeline layout 2"    16) Airflow off
   5) Status            11) Open URLs
   6) Run prediction    12) Full auto (1, 2, 3, 4, wait, 6)
   0) Quit
EOF
}

# Runs one option in a subshell with errexit, so a failed step ends the option, not the menu.
dispatch() {
  local fn="$1" rc=0
  set +e
  (
    set -e
    "$fn"
  )
  rc=$?
  set -e
  if [ "$rc" -ne 0 ]; then
    printf '%soption stopped (exit code %s)%s\n' "$RED" "$rc" "$RESET"
  fi
}

main() {
  local choice
  while true; do
    menu
    read -r -p "> " choice || {
      printf '\n'
      exit 0
    }
    case "$choice" in
      0 | q | quit | exit) exit 0 ;;
      1) dispatch opt_preflight ;;
      2) dispatch opt_start_stack ;;
      3) dispatch opt_traffic ;;
      4) dispatch opt_spark ;;
      5) dispatch opt_status ;;
      6) dispatch opt_predict ;;
      7) dispatch opt_fault ;;
      8) dispatch opt_heal ;;
      9) dispatch opt_airflow_grafana ;;
      10) dispatch opt_reset_layout ;;
      11) dispatch opt_urls ;;
      12) dispatch opt_full_auto ;;
      13) dispatch opt_stop ;;
      14) dispatch opt_kafka_ui_on ;;
      15) dispatch opt_kafka_ui_off ;;
      16) dispatch opt_airflow_off ;;
      "") ;;
      *) warn "unknown option: $choice" ;;
    esac
  done
}

main "$@"
