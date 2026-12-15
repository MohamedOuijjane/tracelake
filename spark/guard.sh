#!/usr/bin/env bash
# Startup checks for the Spark jobs, run inside spark-master by the Makefile.
# Usage: bash /opt/tracelake/spark/guard.sh <command> <job> [timeout_seconds]
#
#   running <job>             exit 0 if a driver of spark/jobs/<job>.py runs in this container
#   wait-executor <job> [s]   wait until the application of <job> has an executor (default 900 s)
#   stop <job> [s]            stop every process of <job> (TERM, then KILL after s seconds, default 30)
#
# In client mode every driver runs here, so its spark-submit process is visible in /proc from
# the moment it starts, before the application registers with the master.
# An application only registers once spark-submit has resolved its --packages, so "has an
# executor" also means the Ivy cache (spark-ivy volume) is complete. Two spark-submit runs on an
# empty cache download into it at the same time and corrupt it (unresolved dependency), so the
# first job must reach this point before any other job starts.
set -euo pipefail

USAGE="usage: guard.sh running|wait-executor|stop <job> [timeout_seconds]"
CMD="${1:?$USAGE}"
JOB="${2:?$USAGE}"
TIMEOUT="${3:-}"
MASTER_JSON="${SPARK_MASTER_JSON:-http://localhost:8080/json/}"

# Prints the pid of every process of <job>: submit.sh before it execs spark-submit, then
# spark-submit, java and the Python driver. The brackets keep the pattern from matching the
# command line of grep itself. The image has no pgrep or pkill.
job_pids() {
  local f pid
  for f in /proc/[0-9]*/cmdline; do
    pid="${f#/proc/}"
    pid="${pid%/cmdline}"
    [ "$pid" = "$$" ] && continue
    if tr '\0' ' ' < "$f" 2>/dev/null | grep -qE -- "jobs/${JOB}[.]py|submit[.]sh ${JOB}( |\$)"; then
      echo "$pid"
    fi
  done
}

job_running() {
  [ -n "$(job_pids)" ]
}

# Cores granted to the running application named <job>, 0 when it is not registered yet.
granted_cores() {
  curl -fsS --max-time 5 "$MASTER_JSON" 2>/dev/null | python3 -c '
import json, sys
name = sys.argv[1]
try:
    apps = json.load(sys.stdin).get("activeapps", [])
except ValueError:
    apps = []
print(sum(a.get("cores", 0) for a in apps if a.get("name") == name and a.get("state") == "RUNNING"))
' "$JOB"
}

case "$CMD" in
  running)
    job_running
    ;;
  wait-executor)
    TIMEOUT="${TIMEOUT:-900}"
    deadline=$((SECONDS + TIMEOUT))
    while true; do
      if [ "$(granted_cores)" -gt 0 ]; then
        echo "$JOB has an executor"
        exit 0
      fi
      if ! job_running; then
        echo "$JOB stopped before it got an executor" >&2
        exit 1
      fi
      if [ "$SECONDS" -ge "$deadline" ]; then
        echo "$JOB has no executor after ${TIMEOUT} s" >&2
        exit 1
      fi
      echo "waiting for $JOB: resolving packages or waiting for a free core ($((deadline - SECONDS)) s left)"
      sleep 10
    done
    ;;
  stop)
    TIMEOUT="${TIMEOUT:-30}"
    pids="$(job_pids)"
    if [ -z "$pids" ]; then
      echo "$JOB is not running"
      exit 0
    fi
    # shellcheck disable=SC2086 # one pid per word
    kill -TERM $pids 2>/dev/null || true
    deadline=$((SECONDS + TIMEOUT))
    while job_running; do
      if [ "$SECONDS" -ge "$deadline" ]; then
        pids="$(job_pids)"
        echo "$JOB still runs after ${TIMEOUT} s, sending KILL" >&2
        # shellcheck disable=SC2086
        [ -z "$pids" ] || kill -KILL $pids 2>/dev/null || true
        sleep 1
        break
      fi
      sleep 1
    done
    if job_running; then
      echo "$JOB could not be stopped" >&2
      exit 1
    fi
    echo "$JOB stopped"
    ;;
  *)
    echo "unknown command: $CMD" >&2
    exit 2
    ;;
esac
