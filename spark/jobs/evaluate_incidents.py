"""Measure root-cause precision, incident recall, and live detection delay."""

from __future__ import annotations

import argparse
import csv
import json
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path


def timestamp(value: str) -> datetime:
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise ValueError(f"Timestamp must include a timezone: {value}")
    return result


def evaluation_input_path(value: str) -> Path:
    directory = Path.cwd()
    path = (directory / value).resolve()
    if not path.is_relative_to(directory) or not path.is_file():
        raise argparse.ArgumentTypeError("expected an existing file inside the working directory")
    return path


@dataclass(frozen=True)
class Incident:
    incident_id: str
    target_service: str
    start: datetime
    end: datetime


def read_incidents(path: Path) -> list[Incident]:
    with path.open(newline="", encoding="utf-8-sig") as source:
        incidents = []
        for row in csv.DictReader(source):
            incident = Incident(
                row["incident_id"],
                row["target_service"],
                timestamp(row["start_ts"]),
                timestamp(row["end_ts"]),
            )
            if incident.end <= incident.start:
                raise ValueError(f"Incident {incident.incident_id} must have a positive duration")
            incidents.append(incident)
    if not incidents:
        raise ValueError("The incident log has no completed runs")
    return incidents


def evaluate(incidents: list[Incident], detections: list[dict], grace_seconds: int = 0) -> dict:
    faults = [incident for incident in incidents if incident.target_service != "none"]
    controls = [incident for incident in incidents if incident.target_service == "none"]
    first_delays = {}
    correct = false = control_alerts = 0
    grace = timedelta(seconds=grace_seconds)
    for detection in detections:
        service = detection["root_cause"]
        if service is None:
            continue
        emitted = timestamp(detection["detected_at"])
        start = timestamp(detection["window_start"])
        end = timestamp(detection["window_end"])
        if not start < end <= emitted:
            raise ValueError("Expected window_start < window_end <= detected_at")

        in_control = any(control.start <= emitted < control.end for control in controls)
        matches = [
            fault
            for fault in faults
            if service == fault.target_service
            and fault.start <= emitted < fault.end + grace
            and start < fault.end
            and end > fault.start
        ]
        if in_control or not matches:
            false += 1
            control_alerts += int(in_control)
            continue
        correct += 1
        fault = max(matches, key=lambda item: item.start)
        delay = (emitted - fault.start).total_seconds()
        first_delays[fault.incident_id] = min(delay, first_delays.get(fault.incident_id, delay))

    return {
        "precision": correct / (correct + false) if correct + false else None,
        "recall": len(first_delays) / len(faults) if faults else None,
        "correct_alerts": correct,
        "false_alerts": false,
        "control_alerts": control_alerts,
        "fault_incidents": len(faults),
        "detection_delay_seconds": {
            fault.incident_id: first_delays.get(fault.incident_id) for fault in faults
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--incidents", required=True, type=evaluation_input_path)
    parser.add_argument(
        "--detections", required=True, type=evaluation_input_path, help="Root-cause JSONL output"
    )
    parser.add_argument("--grace-seconds", type=int, default=0)
    args = parser.parse_args()
    if args.grace_seconds < 0:
        parser.error("--grace-seconds must be non-negative")
    try:
        incidents = read_incidents(args.incidents)
        with args.detections.open(encoding="utf-8-sig") as source:
            detections = [json.loads(line) for line in source if line.strip()]
        result = evaluate(incidents, detections, args.grace_seconds)
    except (OSError, KeyError, ValueError) as error:
        parser.error(str(error))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
