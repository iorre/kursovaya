"""Read SQLite state and publish operational metrics for Prometheus."""
from __future__ import annotations

import json
import os
import time

from prometheus_client import Gauge, start_http_server

from run_demo import connect_db

CASES = Gauge("antifraud_cases", "Fraud cases by status", ["status"])
CASE_GROUPS = Gauge("antifraud_case_groups", "Grouped frequent-operation incidents by status", ["status"])
DECISIONS = Gauge("antifraud_decisions", "Decisions by action", ["action"])
REASON_CASES = Gauge("antifraud_reason_cases", "Cases containing a decision reason", ["reason"])
LATEST_P95 = Gauge("antifraud_processing_latest_p95_ms", "Processing p95 from the latest completed run")
LATEST_THROUGHPUT = Gauge("antifraud_processing_latest_throughput_eps", "Throughput from the latest completed run")
LATEST_FINISHED = Gauge("antifraud_processing_latest_finished_timestamp_seconds", "Unix timestamp of the latest completed run")
MODEL_CASES = Gauge("antifraud_model_cases", "Cases containing the ML-01 signal")
AUTO_RESOLVED = Gauge("antifraud_auto_resolved_cases", "Cases automatically resolved by ML-01", ["outcome"])
PIPELINE_EVENTS = Gauge("antifraud_processing_events", "Pipeline events by outcome", ["outcome"])


def update_metrics():
    db = connect_db(read_only=True)
    try:
        for status in ("OPEN", "CLOSED"):
            count = db.execute("SELECT COUNT(*) FROM fraud_case WHERE status=?", (status,)).fetchone()[0]
            CASES.labels(status).set(count)
            group_count = db.execute("SELECT COUNT(*) FROM fraud_case_group WHERE status=?", (status,)).fetchone()[0]
            CASE_GROUPS.labels(status).set(group_count)
        for action in ("ALLOW", "REVIEW"):
            count = db.execute("SELECT COUNT(*) FROM decision WHERE action=?", (action,)).fetchone()[0]
            DECISIONS.labels(action).set(count)
        counts = {}
        for row in db.execute("SELECT reasons FROM decision"):
            try:
                for reason in json.loads(row["reasons"]):
                    counts[reason] = counts.get(reason, 0) + 1
            except (TypeError, json.JSONDecodeError):
                continue
        for reason in ("R-01", "R-02", "R-03", "R-04", "ML-01"):
            REASON_CASES.labels(reason).set(counts.get(reason, 0))
        MODEL_CASES.set(counts.get("ML-01", 0))
        for outcome in ("FRAUD", "LEGITIMATE"):
            count = db.execute("""SELECT COUNT(*) FROM fraud_case WHERE status='CLOSED'
                AND outcome=? AND updated_by LIKE 'ml-auto-%'""", (outcome,)).fetchone()[0]
            AUTO_RESOLVED.labels(outcome).set(count)
        totals = db.execute("""SELECT COALESCE(SUM(accepted_count),0) AS accepted,
            COALESCE(SUM(duplicate_count),0) AS duplicate,
            COALESCE(SUM(quarantined_count),0) AS quarantined,
            COALESCE(SUM(error_count),0) AS error FROM processing_run""").fetchone()
        for outcome in ("accepted", "duplicate", "quarantined", "error"):
            PIPELINE_EVENTS.labels(outcome).set(totals[outcome])
        latest = db.execute("SELECT finished_at,throughput_eps,processing_p95_ms FROM processing_run WHERE finished_at IS NOT NULL ORDER BY finished_at DESC LIMIT 1").fetchone()
        if latest:
            LATEST_P95.set(latest["processing_p95_ms"] or 0)
            LATEST_THROUGHPUT.set(latest["throughput_eps"] or 0)
            try:
                from datetime import datetime
                stamp = datetime.fromisoformat(latest["finished_at"].replace("Z", "+00:00")).timestamp()
                LATEST_FINISHED.set(stamp)
            except (TypeError, ValueError):
                pass
    finally:
        db.close()


def main():
    start_http_server(int(os.getenv("METRICS_PORT", "8000")), addr="0.0.0.0")
    while True:
        try:
            update_metrics()
        except Exception as exc:
            print(f"Metrics refresh failed: {exc}", flush=True)
        time.sleep(int(os.getenv("METRICS_REFRESH_SECONDS", "10")))


if __name__ == "__main__":
    main()
