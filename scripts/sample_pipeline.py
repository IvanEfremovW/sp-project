#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import statistics
import time
import urllib.request
from datetime import UTC, datetime
from pathlib import Path


def get_json(url: str) -> dict:
    with urllib.request.urlopen(url, timeout=10) as response:
        return json.load(response)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--api-url", default="http://127.0.0.1:8000")
    parser.add_argument("--duration", type=int, default=600)
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--output", default="docs/load-test-sample.json")
    args = parser.parse_args()

    started = time.monotonic()
    samples: list[dict] = []
    while time.monotonic() - started < args.duration:
        wall = time.monotonic()
        try:
            overview = get_json(f"{args.api_url.rstrip('/')}/api/overview")
            samples.append(
                {
                    "wall_time": datetime.now(UTC).isoformat(),
                    "elapsed_seconds": round(wall - started, 2),
                    **{
                        key: overview.get(key)
                        for key in [
                            "status",
                            "events_per_second",
                            "processed_total",
                            "duplicate_total",
                            "late_total",
                            "invalid_total",
                            "alerts_total",
                            "active_alerts",
                            "metric_windows_total",
                            "session_windows_total",
                            "processing_errors_total",
                            "consumer_lag",
                            "instances",
                            "active_devices",
                            "last_event_time",
                        ]
                    },
                }
            )
        except Exception as exc:
            samples.append(
                {
                    "wall_time": datetime.now(UTC).isoformat(),
                    "elapsed_seconds": round(wall - started, 2),
                    "error": str(exc),
                }
            )
        time.sleep(max(0.0, args.interval - (time.monotonic() - wall)))

    numeric = [
        s for s in samples
        if "error" not in s and s.get("events_per_second") is not None
    ]
    first = numeric[0] if numeric else {}
    last = numeric[-1] if numeric else {}
    rates = [float(s["events_per_second"]) for s in numeric]
    summary = {
        "started_at": samples[0]["wall_time"] if samples else None,
        "finished_at": samples[-1]["wall_time"] if samples else None,
        "duration_seconds": args.duration,
        "samples": len(samples),
        "errors": sum(1 for s in samples if "error" in s),
        "events_per_second_min": round(min(rates), 3) if rates else None,
        "events_per_second_mean": round(statistics.mean(rates), 3) if rates else None,
        "events_per_second_max": round(max(rates), 3) if rates else None,
        "max_consumer_lag": max(
            [int(s["consumer_lag"]) for s in numeric if s.get("consumer_lag") is not None],
            default=None,
        ),
        "max_instances": max(
            [int(s["instances"]) for s in numeric if s.get("instances") is not None],
            default=None,
        ),
        "processed_delta": (
            int(last["processed_total"]) - int(first["processed_total"])
            if first and last
            else None
        ),
        "duplicate_delta": (
            int(last["duplicate_total"]) - int(first["duplicate_total"])
            if first and last
            else None
        ),
        "late_delta": (
            int(last["late_total"]) - int(first["late_total"])
            if first and last
            else None
        ),
        "invalid_delta": (
            int(last["invalid_total"]) - int(first["invalid_total"])
            if first and last
            else None
        ),
    }
    output = {
        "summary": summary,
        "samples": samples,
    }
    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(output, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
