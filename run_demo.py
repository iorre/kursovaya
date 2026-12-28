"""Runnable educational anti-fraud pipeline: SQLite outbox -> Kafka -> rules/cases."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import random
import sqlite3
import math
import time
import threading
import uuid
from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone
from pathlib import Path

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "transactions")
COUNT = int(os.getenv("EVENT_COUNT", "150"))
DB_PATH = Path(os.getenv("ANTI_FRAUD_DB", "data/antifraud.db"))
RESULTS = Path(os.getenv("ANTI_FRAUD_RESULTS", "results"))
WINDOW_SECONDS = 60
DEFAULT_RULES = {
    "R-01": {"version": "1.0.0", "threshold_minor": 100_000},
    "R-02": {"version": "1.0.0", "velocity_limit": 5, "window_seconds": WINDOW_SECONDS},
    "R-03": {"version": "1.0.0", "amount_window_minor": 250_000, "window_seconds": 300},
    "R-04": {"version": "1.0.0", "start_hour": 0, "end_hour": 6},
    "ML-01": {"version": "0.2.0", "review_probability": 80,
              "auto_legitimate_max": 20, "auto_fraud_min": 90},
}
REQUIRED_FIELDS = {
    "event_id": str, "event_type": str, "schema_version": str,
    "transaction_id": str, "customer_ref": str, "amount_minor": int,
    "currency": str, "event_time": str, "channel": str,
    "source_service": str, "produced_at": str,
}


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def validate_event(event):
    if not isinstance(event, dict):
        return "NOT_AN_OBJECT"
    extra = set(event) - set(REQUIRED_FIELDS)
    if extra:
        return "UNKNOWN_FIELDS"
    for field, expected in REQUIRED_FIELDS.items():
        if field not in event:
            return f"MISSING_{field.upper()}"
        value = event[field]
        if expected is int:
            if isinstance(value, bool) or not isinstance(value, int):
                return f"INVALID_TYPE_{field.upper()}"
        elif not isinstance(value, expected) or not value.strip():
            return f"INVALID_TYPE_OR_EMPTY_{field.upper()}"
    if event["schema_version"] != "1.0.0":
        return "UNSUPPORTED_SCHEMA_VERSION"
    if event["event_type"] != "AntiFraudTransactionCreated":
        return "UNSUPPORTED_EVENT_TYPE"
    for field in ("event_id", "transaction_id"):
        try:
            uuid.UUID(event[field])
        except (ValueError, AttributeError):
            return f"INVALID_{field.upper()}"
    if event["amount_minor"] <= 0 or event["amount_minor"] > 100_000_000_000:
        return "AMOUNT_OUT_OF_RANGE"
    if event["currency"] not in {"RUB"}:
        return "UNSUPPORTED_CURRENCY"
    if event["channel"] not in {"mobile", "web", "api"}:
        return "UNSUPPORTED_CHANNEL"
    try:
        event_time = datetime.fromisoformat(event["event_time"].replace("Z", "+00:00"))
        produced_at = datetime.fromisoformat(event["produced_at"].replace("Z", "+00:00"))
        if event_time.utcoffset() is None or produced_at.utcoffset() is None:
            return "TIMESTAMP_MISSING_TIMEZONE"
    except ValueError:
        return "INVALID_TIMESTAMP"
    return None


def wait_for_kafka():
    last_error = None
    for _ in range(60):
        try:
            admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP, client_id="course-admin")
            try:
                if TOPIC not in admin.list_topics():
                    admin.create_topics([NewTopic(name=TOPIC, num_partitions=1, replication_factor=1)])
            except TopicAlreadyExistsError:
                pass
            finally:
                admin.close()
            return
        except Exception as exc:
            last_error = exc
            time.sleep(2)
    raise RuntimeError(f"Kafka did not become available: {last_error}")


def connect_db(read_only=False):
    if read_only:
        if not DB_PATH.exists():
            raise FileNotFoundError(f"Database is not initialized yet: {DB_PATH}")
        db_uri = f"file:{DB_PATH.resolve().as_posix()}?mode=ro"
        db = sqlite3.connect(db_uri, uri=True, timeout=30)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA query_only=ON")
        return db
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(DB_PATH, timeout=30)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys=ON")
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript("""
    CREATE TABLE IF NOT EXISTS payment_transaction (
      transaction_id TEXT PRIMARY KEY, customer_ref TEXT NOT NULL,
      amount_minor INTEGER NOT NULL, currency TEXT NOT NULL, event_time TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS outbox_event (
      event_id TEXT PRIMARY KEY, transaction_id TEXT NOT NULL, payload TEXT NOT NULL,
      published INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS processed_event (
      event_id TEXT PRIMARY KEY, processed_at TEXT NOT NULL, processing_run_id TEXT NOT NULL,
      status TEXT NOT NULL, error_code TEXT);
    CREATE TABLE IF NOT EXISTS decision (
      decision_id TEXT PRIMARY KEY, event_id TEXT NOT NULL UNIQUE,
      transaction_id TEXT NOT NULL, customer_ref TEXT NOT NULL, action TEXT NOT NULL,
      risk_score INTEGER NOT NULL, reasons TEXT NOT NULL, feature_snapshot TEXT NOT NULL,
      rule_versions TEXT NOT NULL, decision_time TEXT NOT NULL, latency_ms REAL NOT NULL);
    CREATE TABLE IF NOT EXISTS fraud_case (
      case_id TEXT PRIMARY KEY, decision_id TEXT NOT NULL UNIQUE REFERENCES decision(decision_id),
      status TEXT NOT NULL, created_at TEXT NOT NULL, outcome TEXT, closed_at TEXT, updated_by TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS fraud_case_group (
      group_id TEXT PRIMARY KEY, customer_ref TEXT NOT NULL, status TEXT NOT NULL,
      created_at TEXT NOT NULL, outcome TEXT, closed_at TEXT, updated_by TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS fraud_case_group_member (
      group_id TEXT NOT NULL REFERENCES fraud_case_group(group_id),
      case_id TEXT NOT NULL UNIQUE REFERENCES fraud_case(case_id), added_at TEXT NOT NULL,
      PRIMARY KEY(group_id,case_id));
    CREATE TABLE IF NOT EXISTS quarantine (
      quarantine_id TEXT PRIMARY KEY, event_id TEXT, payload_hash TEXT NOT NULL,
      payload TEXT NOT NULL, error_code TEXT NOT NULL, first_seen_at TEXT NOT NULL,
      processing_run_id TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS processing_run (
      processing_run_id TEXT PRIMARY KEY, kind TEXT NOT NULL, started_at TEXT NOT NULL,
      finished_at TEXT, input_count INTEGER NOT NULL DEFAULT 0, accepted_count INTEGER NOT NULL DEFAULT 0,
      duplicate_count INTEGER NOT NULL DEFAULT 0, quarantined_count INTEGER NOT NULL DEFAULT 0,
      error_count INTEGER NOT NULL DEFAULT 0, throughput_eps REAL,
      processing_p50_ms REAL, processing_p95_ms REAL, processing_p99_ms REAL);
    CREATE TABLE IF NOT EXISTS processing_attempt (
      attempt_id TEXT PRIMARY KEY, processing_run_id TEXT NOT NULL, event_id TEXT NOT NULL,
      attempted_at TEXT NOT NULL, result TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS rule_config (
      rule_id TEXT PRIMARY KEY, version TEXT NOT NULL, config_json TEXT NOT NULL, changed_at TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS audit_event (
      audit_id TEXT PRIMARY KEY, actor TEXT NOT NULL, action TEXT NOT NULL,
      object_type TEXT NOT NULL, object_id TEXT NOT NULL, result TEXT NOT NULL, occurred_at TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS batch_snapshot (
      snapshot_id TEXT PRIMARY KEY, imported_at TEXT NOT NULL, row_count INTEGER NOT NULL,
      checksum TEXT NOT NULL, result TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS batch_fact (
      snapshot_id TEXT NOT NULL REFERENCES batch_snapshot(snapshot_id), event_id TEXT NOT NULL,
      customer_ref TEXT NOT NULL, amount_minor INTEGER NOT NULL, alert INTEGER NOT NULL,
      event_time TEXT NOT NULL, rule_versions TEXT NOT NULL, PRIMARY KEY(snapshot_id,event_id));
    """)
    for rule_id, cfg in DEFAULT_RULES.items():
        existing = db.execute("SELECT version,config_json FROM rule_config WHERE rule_id=?", (rule_id,)).fetchone()
        if not existing:
            db.execute("INSERT INTO rule_config VALUES (?,?,?,?)",
                       (rule_id, cfg["version"], json.dumps(cfg), now_iso()))
            continue
        current = json.loads(existing["config_json"])
        missing_defaults = {key: value for key, value in cfg.items() if key not in current}
        if missing_defaults:
            current.update(missing_defaults)
            current["version"] = cfg["version"]
            db.execute("UPDATE rule_config SET version=?,config_json=?,changed_at=? WHERE rule_id=?",
                       (cfg["version"], json.dumps(current), now_iso(), rule_id))
    db.commit()
    return db


def load_rules(db):
    return {r["rule_id"]: {"version": r["version"], **json.loads(r["config_json"])}
            for r in db.execute("SELECT * FROM rule_config")}


def audit(db, actor, action, object_type, object_id, result="SUCCESS"):
    db.execute("INSERT INTO audit_event VALUES (?,?,?,?,?,?,?)",
               (str(uuid.uuid4()), actor, action, object_type, str(object_id), result, now_iso()))


def model_auto_outcome(probability, model_config):
    if probability <= model_config["auto_legitimate_max"]:
        return "LEGITIMATE"
    if probability >= model_config["auto_fraud_min"]:
        return "FRAUD"
    return None


def refresh_case_group_status(db, case_id):
    member = db.execute("SELECT group_id FROM fraud_case_group_member WHERE case_id=?", (case_id,)).fetchone()
    if not member:
        return
    group_id = member["group_id"]
    open_count = db.execute("""SELECT COUNT(*) FROM fraud_case_group_member m
        JOIN fraud_case c USING(case_id) WHERE m.group_id=? AND c.status='OPEN'""", (group_id,)).fetchone()[0]
    if open_count:
        return
    outcomes = {row[0] for row in db.execute("""SELECT DISTINCT c.outcome FROM fraud_case_group_member m
        JOIN fraud_case c USING(case_id) WHERE m.group_id=? AND c.outcome IS NOT NULL""", (group_id,))}
    group_outcome = next(iter(outcomes)) if len(outcomes) == 1 else "MIXED"
    changed = db.execute("""UPDATE fraud_case_group SET status='CLOSED',outcome=?,closed_at=?,updated_by='system'
        WHERE group_id=? AND status='OPEN'""", (group_outcome, now_iso(), group_id)).rowcount
    if changed:
        audit(db, "system", "CLOSE_CASE_GROUP", "fraud_case_group", group_id, group_outcome)


def group_frequent_cases(db, current_case_id, customer_ref, event_time, window_seconds):
    end_time = event_time.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    start_time = (event_time - timedelta(seconds=window_seconds)).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    rows = db.execute("""SELECT c.case_id FROM fraud_case c
        JOIN decision d USING(decision_id) JOIN payment_transaction t USING(transaction_id)
        WHERE d.customer_ref=? AND c.status='OPEN' AND t.event_time>=? AND t.event_time<=?
        ORDER BY t.event_time""", (customer_ref, start_time, end_time)).fetchall()
    case_ids = [row["case_id"] for row in rows]
    if current_case_id not in case_ids:
        case_ids.append(current_case_id)
    if len(case_ids) < 2:
        return None
    group = db.execute("""SELECT group_id FROM fraud_case_group
        WHERE customer_ref=? AND status='OPEN' AND created_at>=?
        ORDER BY created_at DESC LIMIT 1""", (customer_ref, start_time)).fetchone()
    group_id = group["group_id"] if group else str(uuid.uuid4())
    if not group:
        db.execute("INSERT INTO fraud_case_group VALUES (?,?, 'OPEN', ?, NULL, NULL, 'system')",
                   (group_id, customer_ref, now_iso()))
    for member_case_id in case_ids:
        db.execute("INSERT OR IGNORE INTO fraud_case_group_member VALUES (?,?,?)",
                   (group_id, member_case_id, now_iso()))
    return group_id


def resolve_case_by_model(db, case_id, outcome, model_version):
    actor = f"ml-auto-{model_version}"
    changed = db.execute("""UPDATE fraud_case SET status='CLOSED',outcome=?,closed_at=?,updated_by=?
        WHERE case_id=? AND status='OPEN'""", (outcome, now_iso(), actor, case_id)).rowcount
    if changed:
        audit(db, actor, "AUTO_RESOLVE_CASE", "fraud_case", case_id, outcome)
        refresh_case_group_status(db, case_id)
    return bool(changed)


def auto_resolve_eligible_cases(db):
    rules = load_rules(db)
    model_config = rules["ML-01"]
    rows = db.execute("""SELECT c.case_id,d.feature_snapshot FROM fraud_case c
        JOIN decision d USING(decision_id) WHERE c.status='OPEN'""").fetchall()
    resolved = 0
    with db:
        for row in rows:
            try:
                features = json.loads(row["feature_snapshot"])
                probability = int(features["ml_probability"])
            except (TypeError, ValueError, KeyError, json.JSONDecodeError):
                continue
            outcome = model_auto_outcome(probability, model_config)
            if outcome and resolve_case_by_model(db, row["case_id"], outcome, model_config["version"]):
                resolved += 1
    return resolved


def build_source_events(count, invalid_count=0, event_interval_seconds=None):
    rng = random.Random(20261216)
    start = datetime.now(timezone.utc).replace(microsecond=0)
    events = []
    for i in range(count):
        event_id, transaction_id = str(uuid.uuid4()), str(uuid.uuid4())
        elapsed_seconds = i // 10 if event_interval_seconds is None else i * event_interval_seconds
        event_time = start + timedelta(seconds=elapsed_seconds)
        amount_minor = 150_000 if i % 12 == 0 else rng.randint(2_000, 90_000)
        events.append({
            "event_id": event_id, "event_type": "AntiFraudTransactionCreated",
            "schema_version": "1.0.0", "transaction_id": transaction_id,
            "customer_ref": f"customer_{i % 10:02d}", "amount_minor": amount_minor,
            "currency": "RUB", "event_time": event_time.isoformat().replace("+00:00", "Z"),
            "channel": ["mobile", "web", "api"][i % 3],
            "source_service": "synthetic-payment-service", "produced_at": now_iso(),
        })
    for i in range(invalid_count):
        event_id, transaction_id = str(uuid.uuid4()), str(uuid.uuid4())
        events.append({
            "event_id": event_id, "event_type": "AntiFraudTransactionCreated",
            "schema_version": "9.9.9", "transaction_id": transaction_id,
            "customer_ref": f"invalid_customer_{i:02d}", "amount_minor": 10_000,
            "currency": "RUB", "event_time": start.isoformat().replace("+00:00", "Z"),
            "channel": "api", "source_service": "synthetic-invalid-sample", "produced_at": now_iso(),
        })
    return events


def persist_source_event(db, event):
    payload = json.dumps(event, ensure_ascii=False, separators=(",", ":"))
    with db:
        db.execute("INSERT INTO payment_transaction VALUES (?,?,?,?,?)",
                   (event["transaction_id"], event["customer_ref"], event["amount_minor"],
                    event["currency"], event["event_time"]))
        db.execute("INSERT INTO outbox_event(event_id,transaction_id,payload,created_at) VALUES (?,?,?,?)",
                   (event["event_id"], event["transaction_id"], payload, now_iso()))


def create_source_events(db, count, invalid_count=0, event_interval_seconds=None):
    events = build_source_events(count, invalid_count, event_interval_seconds)
    with db:
        for event in events:
            payload = json.dumps(event, ensure_ascii=False, separators=(",", ":"))
            db.execute("INSERT INTO payment_transaction VALUES (?,?,?,?,?)",
                       (event["transaction_id"], event["customer_ref"], event["amount_minor"],
                        event["currency"], event["event_time"]))
            db.execute("INSERT INTO outbox_event(event_id,transaction_id,payload,created_at) VALUES (?,?,?,?)",
                       (event["event_id"], event["transaction_id"], payload, now_iso()))
    return events


def create_run(db, kind):
    run_id = str(uuid.uuid4())
    db.execute("INSERT INTO processing_run(processing_run_id,kind,started_at) VALUES (?,?,?)",
               (run_id, kind, now_iso()))
    db.commit()
    return run_id


def publish_outbox(db, event_ids=None):
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        key_serializer=lambda value: value.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        acks="all", retries=10,
    )
    query = "SELECT event_id,payload FROM outbox_event WHERE published=0 ORDER BY rowid"
    params = ()
    if event_ids is not None:
        ids = list(event_ids)
        if not ids:
            producer.close()
            return []
        query = f"SELECT event_id,payload FROM outbox_event WHERE event_id IN ({','.join('?' for _ in ids)}) ORDER BY rowid"
        params = ids
    rows = db.execute(query, params).fetchall()
    published_ids = []
    try:
        for row in rows:
            event = json.loads(row["payload"])
            producer.send(TOPIC, key=event["customer_ref"], value=event,
                          headers=[("event_id", row["event_id"].encode("utf-8"))]).get(timeout=30)
            published_ids.append(row["event_id"])
        producer.flush()
        with db:
            for event_id in published_ids:
                db.execute("UPDATE outbox_event SET published=1 WHERE event_id=?", (event_id,))
    finally:
        producer.close()
    return published_ids


def publish_stream(db, events, interval_seconds):
    if not events:
        return []
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        key_serializer=lambda value: value.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        acks="all", retries=10,
    )
    published_ids = []
    try:
        for index, event in enumerate(events):
            event["produced_at"] = now_iso()
            persist_source_event(db, event)
            event_id = event["event_id"]
            producer.send(TOPIC, key=event["customer_ref"], value=event,
                          headers=[("event_id", event_id.encode("utf-8"))]).get(timeout=30)
            with db:
                db.execute("UPDATE outbox_event SET published=1 WHERE event_id=?", (event_id,))
            published_ids.append(event_id)
            if interval_seconds > 0 and index + 1 < len(events):
                time.sleep(interval_seconds)
        producer.flush()
    finally:
        producer.close()
    return published_ids


def publish_replay(db, from_time, to_time):
    rows = db.execute("SELECT event_id,payload FROM outbox_event WHERE created_at>=? AND created_at<=? ORDER BY created_at",
                      (from_time, to_time)).fetchall()
    producer = KafkaProducer(bootstrap_servers=BOOTSTRAP,
                             key_serializer=lambda x: x.encode(),
                             value_serializer=lambda x: json.dumps(x, ensure_ascii=False).encode(),
                             acks="all", retries=10)
    try:
        for row in rows:
            event = json.loads(row["payload"])
            producer.send(TOPIC, key=event["customer_ref"], value=event,
                          headers=[("event_id", row["event_id"].encode("utf-8"))]).get(timeout=30)
        producer.flush()
    finally:
        producer.close()
    return [r["event_id"] for r in rows]


def pctl(values, percentile):
    if not values:
        return 0.0
    vals = sorted(values)
    return round(vals[min(len(vals)-1, max(0, math.ceil(len(vals)*percentile)-1))], 3)


def score_events(db, expected_ids, run_id, consumer_ready=None, consumer_timeout_seconds=30):
    expected = set(expected_ids)
    if not expected:
        with db:
            db.execute("UPDATE processing_run SET finished_at=? WHERE processing_run_id=?", (now_iso(), run_id))
        return {"input": 0, "accepted": 0, "duplicates": 0, "quarantined": 0, "errors": 0,
                "throughput_eps": 0, "p50_ms": 0, "p95_ms": 0, "p99_ms": 0, "missing": 0}
    rules = load_rules(db)
    consumer = KafkaConsumer(
        TOPIC, bootstrap_servers=BOOTSTRAP, group_id=f"course-{run_id}",
        auto_offset_reset="earliest", enable_auto_commit=False,
        key_deserializer=lambda value: value.decode("utf-8") if value else None,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        consumer_timeout_ms=int(consumer_timeout_seconds * 1000),
    )
    if consumer_ready is not None:
        consumer_ready.set()
    windows = defaultdict(deque)
    amount_windows = defaultdict(deque)
    latencies, accepted, duplicates, quarantined, errors = [], 0, 0, 0, 0
    started = time.monotonic()
    found = set()
    try:
        for message in consumer:
            event = message.value
            header_id = dict(message.headers or []).get("event_id")
            event_id = (event.get("event_id") if isinstance(event, dict) else None)
            if not event_id and header_id:
                event_id = header_id.decode("utf-8")
            if event_id not in expected or event_id in found:
                continue
            found.add(event_id)
            input_started = time.monotonic()
            existing = db.execute("SELECT status FROM processed_event WHERE event_id=?", (event_id,)).fetchone()
            if existing:
                with db:
                    db.execute("INSERT INTO processing_attempt VALUES (?,?,?,?,?)",
                               (str(uuid.uuid4()), run_id, event_id, now_iso(), "DUPLICATE:"+existing["status"]))
                duplicates += 1
                continue
            error = validate_event(event)
            if error:
                payload = json.dumps(event, ensure_ascii=False, sort_keys=True)
                qid = hashlib.sha256((str(event_id) + payload).encode()).hexdigest()
                with db:
                    db.execute("INSERT OR IGNORE INTO quarantine VALUES (?,?,?,?,?,?,?)",
                               (qid, event_id, hashlib.sha256(payload.encode()).hexdigest(), payload,
                                error, now_iso(), run_id))
                    db.execute("INSERT OR IGNORE INTO processed_event VALUES (?,?,?,?,?)",
                               (event_id or qid, now_iso(), run_id, "QUARANTINED", error))
                    db.execute("INSERT INTO processing_attempt VALUES (?,?,?,?,?)",
                               (str(uuid.uuid4()), run_id, event_id or qid, now_iso(), "QUARANTINED:"+error))
                quarantined += 1
                continue
            when = datetime.fromisoformat(event["event_time"].replace("Z", "+00:00"))
            q = windows[event["customer_ref"]]
            while q and (when-q[0]).total_seconds() > rules["R-02"]["window_seconds"]:
                q.popleft()
            q.append(when)
            amount_q = amount_windows[event["customer_ref"]]
            while amount_q and (when-amount_q[0][0]).total_seconds() > rules["R-03"]["window_seconds"]:
                amount_q.popleft()
            amount_q.append((when, event["amount_minor"]))
            amount_window_minor = sum(amount for _, amount in amount_q)
            hour = when.hour
            reasons, features = [], {"amount_minor": event["amount_minor"], "customer_event_count_window": len(q),
                                     "velocity_window_seconds": rules["R-02"]["window_seconds"],
                                     "customer_amount_minor_window": amount_window_minor,
                                     "amount_window_seconds": rules["R-03"]["window_seconds"],
                                     "event_hour_utc": hour, "channel": event["channel"]}
            if event["amount_minor"] > rules["R-01"]["threshold_minor"]:
                reasons.append("R-01")
            if len(q) > rules["R-02"]["velocity_limit"]:
                reasons.append("R-02")
            if amount_window_minor > rules["R-03"]["amount_window_minor"]:
                reasons.append("R-03")
            if rules["R-04"]["start_hour"] <= hour < rules["R-04"]["end_hour"]:
                reasons.append("R-04")

            # Lightweight, versioned anomaly model for the educational demo.
            # Coefficients are intentionally visible and are not trained on labeled data.
            amount_ratio = min(event["amount_minor"] / max(rules["R-01"]["threshold_minor"], 1), 2.0)
            velocity_ratio = min(len(q) / max(rules["R-02"]["velocity_limit"], 1), 2.0)
            cumulative_ratio = min(amount_window_minor / max(rules["R-03"]["amount_window_minor"], 1), 2.0)
            off_hours = int(rules["R-04"]["start_hour"] <= hour < rules["R-04"]["end_hour"])
            api_channel = int(event["channel"] == "api")
            model_logit = -4.5 + 0.9 * amount_ratio + 1.4 * velocity_ratio + 1.4 * cumulative_ratio + 0.8 * off_hours + 0.5 * api_channel
            model_probability = round(100 / (1 + math.exp(-model_logit)))
            features["ml_probability"] = model_probability
            features["ml_model_version"] = rules["ML-01"]["version"]
            auto_outcome = model_auto_outcome(model_probability, rules["ML-01"])
            if model_probability >= rules["ML-01"]["review_probability"] or auto_outcome == "FRAUD":
                reasons.append("ML-01")
            features["ml_auto_outcome"] = auto_outcome if reasons else None
            action = "REVIEW" if reasons else "ALLOW"
            score = min(100, max(30 * len([reason for reason in reasons if reason != "ML-01"]), model_probability))
            decision_id = str(uuid.uuid5(uuid.NAMESPACE_URL, "decision:"+event_id))
            latency = (time.monotonic()-input_started)*1000
            used_versions = set(reasons) | {"ML-01"}
            rule_versions = {rid: rules[rid]["version"] for rid in used_versions}
            with db:
                db.execute("INSERT INTO processed_event VALUES (?,?,?,?,NULL)",
                           (event_id, now_iso(), run_id, "PROCESSED"))
                db.execute("INSERT INTO decision VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                           (decision_id, event_id, event["transaction_id"], event["customer_ref"], action,
                            score, json.dumps(reasons), json.dumps(features), json.dumps(rule_versions), now_iso(), latency))
                if action == "REVIEW":
                    case_id = str(uuid.uuid5(uuid.NAMESPACE_URL, "case:"+event_id))
                    db.execute("INSERT INTO fraud_case VALUES (?,?, 'OPEN', ?, NULL, NULL, 'system')",
                               (case_id, decision_id, now_iso()))
                    if "R-02" in reasons:
                        group_frequent_cases(db, case_id, event["customer_ref"], when,
                                             rules["R-02"]["window_seconds"])
                    if auto_outcome:
                        resolve_case_by_model(db, case_id, auto_outcome, rules["ML-01"]["version"])
                db.execute("INSERT INTO processing_attempt VALUES (?,?,?,?,?)",
                           (str(uuid.uuid4()), run_id, event_id, now_iso(), "PROCESSED"))
            accepted += 1
            latencies.append(latency)
            if len(found) == len(expected):
                break
    finally:
        consumer.close()
    missing = expected - found
    if missing:
        errors += len(missing)
    elapsed = max(time.monotonic()-started, 0.000001)
    throughput = accepted / elapsed
    with db:
        db.execute("UPDATE processing_run SET finished_at=?,input_count=?,accepted_count=?,duplicate_count=?,quarantined_count=?,error_count=?,throughput_eps=?,processing_p50_ms=?,processing_p95_ms=?,processing_p99_ms=? WHERE processing_run_id=?",
                   (now_iso(), len(found), accepted, duplicates, quarantined, errors, throughput,
                    pctl(latencies,.50), pctl(latencies,.95), pctl(latencies,.99), run_id))
    return {"input": len(found), "accepted": accepted, "duplicates": duplicates,
            "quarantined": quarantined, "errors": errors, "throughput_eps": round(throughput,2),
            "p50_ms": pctl(latencies,.50), "p95_ms": pctl(latencies,.95), "p99_ms": pctl(latencies,.99),
            "missing": len(missing)}


def export_results(db, run_id):
    RESULTS.mkdir(parents=True, exist_ok=True)
    empty_headers = {
        "audit_log.csv": ["audit_id", "actor", "action", "object_type", "object_id", "result", "occurred_at"],
        "quarantine.csv": ["quarantine_id", "event_id", "error_code", "first_seen_at", "processing_run_id", "payload_hash"],
        "decisions.csv": ["decision_id", "event_id", "transaction_id", "customer_ref", "action", "risk_score", "reasons", "feature_snapshot", "rule_versions", "decision_time", "latency_ms"],
        "fraud_cases.csv": ["case_id", "group_id", "status", "created_at", "outcome", "closed_at", "updated_by", "event_id", "customer_ref", "risk_score", "reasons", "rule_versions"],
        "pipeline_metrics.csv": ["processing_run_id", "kind", "started_at", "finished_at", "input_count", "accepted_count", "duplicate_count", "quarantined_count", "error_count", "throughput_eps", "processing_p50_ms", "processing_p95_ms", "processing_p99_ms"],
        "batch_summary.csv": ["snapshot_id", "customer_ref", "transaction_count", "amount_minor_total", "alert_count", "period_from", "period_to", "rule_versions"],
    }
    def export(name, sql, params=()):
        rows = [dict(r) for r in db.execute(sql, params)]
        with (RESULTS/name).open("w", newline="", encoding="utf-8-sig") as f:
            fields = list(rows[0]) if rows else empty_headers[name]
            writer = csv.DictWriter(f, fieldnames=fields)
            writer.writeheader(); writer.writerows(rows)
    export("decisions.csv", "SELECT * FROM decision ORDER BY decision_time")
    export("fraud_cases.csv", "SELECT c.case_id,gm.group_id,c.status,c.created_at,c.outcome,c.closed_at,c.updated_by,d.event_id,d.customer_ref,d.risk_score,d.reasons,d.rule_versions FROM fraud_case c JOIN decision d USING(decision_id) LEFT JOIN fraud_case_group_member gm USING(case_id) ORDER BY c.created_at")
    export("audit_log.csv", "SELECT * FROM audit_event ORDER BY occurred_at")
    export("quarantine.csv", "SELECT quarantine_id,event_id,error_code,first_seen_at,processing_run_id,payload_hash FROM quarantine ORDER BY first_seen_at")
    export("pipeline_metrics.csv", "SELECT * FROM processing_run ORDER BY started_at")
    export("batch_summary.csv", "SELECT snapshot_id,customer_ref,COUNT(*) transaction_count,SUM(amount_minor) amount_minor_total,SUM(alert) alert_count,MIN(event_time) period_from,MAX(event_time) period_to,rule_versions FROM batch_fact GROUP BY snapshot_id,customer_ref,rule_versions ORDER BY snapshot_id,customer_ref")
    events = db.execute("SELECT payload FROM outbox_event ORDER BY created_at").fetchall()
    all_events = [json.loads(row["payload"]) for row in events]
    with (RESULTS/"source_events.jsonl").open("w", encoding="utf-8") as f:
        for row in events:
            f.write(row["payload"]+"\n")
    with (RESULTS/"events.jsonl").open("w", encoding="utf-8") as f:
        for event in all_events:
            if validate_event(event) is None:
                f.write(json.dumps(event, ensure_ascii=False)+"\n")


def import_snapshot(db, snapshot_id, events):
    existing = db.execute("SELECT * FROM batch_snapshot WHERE snapshot_id=?", (snapshot_id,)).fetchone()
    digest_input = "\n".join(json.dumps(e, sort_keys=True, ensure_ascii=False) for e in events)
    checksum = hashlib.sha256(digest_input.encode()).hexdigest()
    if existing:
        result = "SKIPPED_ALREADY_IMPORTED" if existing["checksum"] == checksum else "ERROR_SNAPSHOT_ID_CHECKSUM_MISMATCH"
        with db:
            db.execute("UPDATE batch_snapshot SET result=? WHERE snapshot_id=?", (result, snapshot_id))
        return result
    with db:
        db.execute("INSERT INTO batch_snapshot VALUES (?,?,?,?,?)", (snapshot_id, now_iso(), len(events), checksum, "IMPORTED"))
        for event in events:
            decision = db.execute("SELECT action,rule_versions FROM decision WHERE event_id=?", (event["event_id"],)).fetchone()
            db.execute("INSERT INTO batch_fact VALUES (?,?,?,?,?,?,?)",
                       (snapshot_id, event["event_id"], event["customer_ref"], event["amount_minor"],
                        int(bool(decision and decision["action"] == "REVIEW")), event["event_time"],
                        decision["rule_versions"] if decision else "{}"))
    return "IMPORTED"


def command_demo(args):
    db = connect_db()
    events = create_source_events(db, args.count, args.invalid_samples)
    wait_for_kafka()
    run_id = create_run(db, "DEMO")
    ids = publish_outbox(db)
    stats = score_events(db, ids, run_id)
    status = import_snapshot(db, "snapshot-"+run_id, [e for e in events if validate_event(e) is None])
    export_results(db, run_id)
    print(json.dumps({"processing_run_id": run_id, "created": len(events), "published": len(ids),
                      "snapshot": status, **stats}, ensure_ascii=False, indent=2))
    print("Files written to", RESULTS.resolve())
    db.close()
    if stats["missing"]:
        raise SystemExit("Not all generated events were consumed; inspect pipeline_metrics.csv and Kafka.")


def command_stream(args):
    db = connect_db()
    events = build_source_events(args.count, event_interval_seconds=args.interval)
    run_id = create_run(db, "LIVE_STREAM")
    ids = [event["event_id"] for event in events]
    ready = threading.Event()
    worker_result, worker_error = {}, []

    def consume_stream():
        worker_db = connect_db()
        try:
            worker_result["stats"] = score_events(worker_db, ids, run_id, consumer_ready=ready,
                                                   consumer_timeout_seconds=max(30, args.interval + 10))
        except BaseException as exc:
            worker_error.append(exc)
            ready.set()
        finally:
            worker_db.close()

    worker = threading.Thread(target=consume_stream, name="antifraud-live-consumer", daemon=True)
    worker.start()
    if not ready.wait(timeout=30):
        db.close()
        raise RuntimeError("Live Kafka consumer did not become ready")
    if worker_error:
        db.close()
        raise RuntimeError(f"Live Kafka consumer failed: {worker_error[0]}") from worker_error[0]
    print(f"Live stream started: {len(events)} events, {args.interval:g}s interval.", flush=True)
    published_ids = publish_stream(db, events, args.interval)
    worker.join(timeout=max(30, args.count * args.interval + 30))
    if worker.is_alive():
        db.close()
        raise RuntimeError("Live Kafka consumer did not finish within the expected time")
    if worker_error:
        db.close()
        raise RuntimeError(f"Live Kafka consumer failed: {worker_error[0]}") from worker_error[0]
    stats = worker_result["stats"]
    snapshot = import_snapshot(db, "snapshot-"+run_id, events)
    export_results(db, run_id)
    print(json.dumps({"processing_run_id": run_id, "created": len(events), "published": len(published_ids),
                      "snapshot": snapshot, **stats}, ensure_ascii=False, indent=2), flush=True)
    print("Files written to", RESULTS.resolve(), flush=True)
    db.close()
    if stats["missing"]:
        raise SystemExit("Not all streamed events were consumed; inspect pipeline_metrics.csv and Kafka.")


def command_seed(args):
    db = connect_db()
    events = create_source_events(db, args.count)
    print(f"Persisted {len(events)} synthetic transactions and outbox records.")
    print("No Kafka connection was needed; run publish-pending after the broker is available.")
    db.close()


def command_publish_pending(_args):
    wait_for_kafka()
    db = connect_db()
    ids = [r[0] for r in db.execute("SELECT event_id FROM outbox_event WHERE published=0 ORDER BY rowid")]
    if not ids:
        print("Outbox is empty; nothing to publish.")
        db.close()
        return
    run_id = create_run(db, "OUTBOX_RECOVERY")
    published = publish_outbox(db)
    stats = score_events(db, published, run_id)
    events = [json.loads(r[0]) for r in db.execute(
        f"SELECT payload FROM outbox_event WHERE event_id IN ({','.join('?' for _ in published)})", published)]
    import_snapshot(db, "snapshot-"+run_id, [e for e in events if validate_event(e) is None])
    export_results(db, run_id)
    print(json.dumps({"processing_run_id": run_id, "published": len(published), **stats}, ensure_ascii=False, indent=2))
    db.close()


def command_import_snapshot(args):
    db = connect_db()
    events = []
    with Path(args.file).open(encoding="utf-8") as source:
        for line_no, line in enumerate(source, 1):
            if line.strip():
                try:
                    events.append(json.loads(line))
                except json.JSONDecodeError as exc:
                    raise SystemExit(f"Invalid JSON on line {line_no}: {exc}")
    invalid = [(i, validate_event(e)) for i, e in enumerate(events, 1) if validate_event(e)]
    if invalid:
        raise SystemExit(f"Snapshot contains invalid rows; first invalid row {invalid[0][0]}: {invalid[0][1]}")
    result = import_snapshot(db, args.snapshot_id, events)
    export_results(db, "")
    print(json.dumps({"snapshot_id": args.snapshot_id, "rows": len(events), "result": result}, ensure_ascii=False))
    db.close()


def command_replay(args):
    wait_for_kafka()
    db = connect_db()
    run_id = create_run(db, "REPLAY")
    event_ids = publish_replay(db, args.from_time, args.to_time)
    with db:
        for event_id in event_ids:
            db.execute("INSERT INTO processing_attempt VALUES (?,?,?,?,?)",
                       (str(uuid.uuid4()), run_id, event_id, now_iso(), "REPLAY_REQUESTED"))
    stats = score_events(db, event_ids, run_id)
    export_results(db, run_id)
    print(json.dumps({"processing_run_id": run_id, "replayed": len(event_ids), **stats}, ensure_ascii=False, indent=2))
    db.close()


def command_resolve(args):
    db = connect_db()
    with db:
        row = db.execute("SELECT status FROM fraud_case WHERE case_id=?", (args.case_id,)).fetchone()
        if not row:
            raise SystemExit("Case not found")
        if row["status"] != "OPEN":
            raise SystemExit("Only OPEN cases can be resolved")
        db.execute("UPDATE fraud_case SET status='CLOSED',outcome=?,closed_at=?,updated_by=? WHERE case_id=?",
                   (args.outcome, now_iso(), args.actor, args.case_id))
        audit(db, args.actor, "RESOLVE_CASE", "fraud_case", args.case_id)
        refresh_case_group_status(db, args.case_id)
    export_results(db, "")
    db.close()
    print("Case closed and audit record written.")


def command_show_case(args):
    db = connect_db()
    row = db.execute("""SELECT c.case_id,c.status,c.created_at,c.outcome,c.closed_at,
        d.event_id,d.customer_ref,d.action,d.risk_score,d.reasons,d.feature_snapshot,d.rule_versions
        FROM fraud_case c JOIN decision d USING(decision_id) WHERE c.case_id=?""", (args.case_id,)).fetchone()
    if not row:
        raise SystemExit("Case not found")
    with db:
        audit(db, args.actor, "ACCESS_CASE", "fraud_case", args.case_id)
    export_results(db, "")
    print(json.dumps(dict(row), ensure_ascii=False, indent=2))
    db.close()


def command_rule(args):
    if args.rule_id != "ML-01" and args.setting != "review_probability":
        raise SystemExit("--setting is only available for ML-01")
    if args.rule_id != "ML-01" and args.value < 1:
        raise SystemExit("Rule value must be positive")
    if args.rule_id == "ML-01" and not 0 <= args.value <= 100:
        raise SystemExit("ML-01 thresholds must be between 0 and 100")
    if args.rule_id == "ML-01" and args.setting == "review_probability" and args.value < 1:
        raise SystemExit("review_probability must be between 1 and 100")
    db = connect_db()
    with db:
        row = db.execute("SELECT version,config_json FROM rule_config WHERE rule_id=?", (args.rule_id,)).fetchone()
        if not row:
            raise SystemExit("Unknown rule; use R-01, R-02, R-03, or ML-01")
        major, minor, patch = (int(x) for x in row["version"].split("."))
        version = f"{major}.{minor}.{patch+1}"
        cfg = json.loads(row["config_json"])
        setting = args.setting if args.rule_id == "ML-01" else {
            "R-01": "threshold_minor", "R-02": "velocity_limit", "R-03": "amount_window_minor"}[args.rule_id]
        cfg[setting] = args.value
        if args.rule_id == "ML-01" and cfg["auto_legitimate_max"] >= cfg["auto_fraud_min"]:
            raise SystemExit("LEGITIMATE auto threshold must be lower than FRAUD auto threshold")
        cfg["version"] = version
        db.execute("UPDATE rule_config SET version=?,config_json=?,changed_at=? WHERE rule_id=?",
                   (version, json.dumps(cfg), now_iso(), args.rule_id))
        audit(db, args.actor, "CHANGE_RULE", "rule_config", args.rule_id)
    auto_resolved = auto_resolve_eligible_cases(db) if args.rule_id == "ML-01" else 0
    export_results(db, "")
    db.close()
    print(f"{args.rule_id} updated to version {version}; audit record written; ML auto-resolved {auto_resolved} open cases.")


def main():
    parser = argparse.ArgumentParser(description="Учебный стенд потокового антифрода")
    sub = parser.add_subparsers(dest="command", required=True)
    demo = sub.add_parser("demo", help="сгенерировать события и выполнить сквозную обработку")
    demo.add_argument("--count", type=int, default=COUNT)
    demo.add_argument("--invalid-samples", type=int, default=0,
                      help="добавить сообщения с неизвестной версией схемы для проверки карантина")
    demo.set_defaults(func=command_demo)
    stream = sub.add_parser("stream", help="публиковать события в Kafka с интервалом и обрабатывать по мере поступления")
    stream.add_argument("--count", type=int, default=COUNT)
    stream.add_argument("--interval", type=float, default=float(os.getenv("STREAM_INTERVAL_SECONDS", "0.5")),
                        help="пауза между событиями в секундах")
    stream.set_defaults(func=command_stream)
    seed = sub.add_parser("seed", help="записать источник/outbox, в том числе при недоступном Kafka")
    seed.add_argument("--count", type=int, default=COUNT)
    seed.set_defaults(func=command_seed)
    publish = sub.add_parser("publish-pending", help="опубликовать накопленный outbox после восстановления Kafka")
    publish.set_defaults(func=command_publish_pending)
    snapshot = sub.add_parser("import-snapshot", help="идемпотентный импорт JSONL-среза истории")
    snapshot.add_argument("--snapshot-id", required=True)
    snapshot.add_argument("--file", required=True)
    snapshot.set_defaults(func=command_import_snapshot)
    replay = sub.add_parser("replay", help="повторно опубликовать исходные события за интервал UTC")
    replay.add_argument("--from-time", required=True, help="ISO-8601 UTC, например 2026-12-16T00:00:00Z")
    replay.add_argument("--to-time", required=True)
    replay.set_defaults(func=command_replay)
    resolve = sub.add_parser("resolve-case", help="закрыть кейс с результатом расследования")
    resolve.add_argument("--case-id", required=True)
    resolve.add_argument("--outcome", choices=["FRAUD", "LEGITIMATE"], required=True)
    resolve.add_argument("--actor", required=True)
    resolve.set_defaults(func=command_resolve)
    show_case = sub.add_parser("show-case", help="посмотреть кейс и записать действие доступа в аудит")
    show_case.add_argument("--case-id", required=True)
    show_case.add_argument("--actor", required=True)
    show_case.set_defaults(func=command_show_case)
    rule = sub.add_parser("set-rule", help="изменить порог и зарегистрировать аудит")
    rule.add_argument("--rule-id", choices=["R-01", "R-02", "R-03", "ML-01"], required=True)
    rule.add_argument("--setting", choices=["review_probability", "auto_legitimate_max", "auto_fraud_min"],
                      default="review_probability", help="ML-01 setting to update")
    rule.add_argument("--value", type=int, required=True)
    rule.add_argument("--actor", required=True)
    rule.set_defaults(func=command_rule)
    args = parser.parse_args()
    if getattr(args, "count", 1) < 1:
        parser.error("--count must be positive")
    if getattr(args, "interval", 0) < 0:
        parser.error("--interval must not be negative")
    args.func(args)


if __name__ == "__main__":
    main()
