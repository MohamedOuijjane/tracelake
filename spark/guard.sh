#!/usr/bin/env bash
# Startup checks for the Spark jobs, run inside spark-master by the Makefile.
# Usage: bash /opt/tracelake/spark/guard.sh <command> <job> [timeout_seconds]
#
#   running <job>             exit 0 if a driver of spark/jobs/<job>.py runs in this container
#   wait-executor <job> [s]   wait until the application of <job> has an executor (default 900 s)
#
# In client mode every driver runs here, so its spark-submit process is visible in /proc from
# the moment it starts, before the application registers with the master.
# An application only registers once spark-submit has resolved its --packages, so "has an
# executor" also means the Ivy cache (spark-ivy volume) is complete. Two spark-submit runs on an
# empty cache download into it at the same time and corrupt it (unresolved dependency), so the
# first job must reach this point before any other job starts.
set -euo pipefail

CMD="${1:?usage: guard.sh running|wait-executor <job> [timeout_seconds]}"
JOB="${2:?usage: guard.sh running|wait-executor <job> [timeout_seconds]}"
TIMEOUT="${3:-900}"
MASTER_JSON="${SPARK_MASTER_JSON:-http://localhost:8080/json/}"

job_running() {
  # Matches submit.sh before it execs spark-submit, then spark-submit, java and the Python
  # driver. The brackets keep the pattern from matching the command line of grep itself.
  local f
  for f in /proc/[0-9]*/cmdline; do
    if tr '\0' ' ' < "$f" 2>/dev/null | grep -qE -- "jobs/${JOB}[.]py|submit[.]sh ${JOB}( |\$)"; then
      return 0
    fi
  done
  return 1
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
  *)
    echo "unknown command: $CMD" >&2
    exit 2
    ;;
esac
