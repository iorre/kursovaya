"""Analyst workbench for reviewing and resolving fraud cases."""
from __future__ import annotations

import json
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from run_demo import (auto_resolve_eligible_cases, audit, connect_db, export_results,
                      now_iso, refresh_case_group_status)

app = FastAPI(title="Anti-fraud analyst workbench", docs_url="/api/docs")
WEB_DIR = Path(__file__).parent / "web"


class Resolution(BaseModel):
    outcome: str = Field(pattern="^(FRAUD|LEGITIMATE)$")
    actor: str = Field(min_length=1, max_length=80)


class RuleChange(BaseModel):
    value: int = Field(ge=0, le=100_000_000_000)
    actor: str = Field(min_length=1, max_length=80)
    setting: str = Field(default="review_probability", pattern="^(review_probability|auto_legitimate_max|auto_fraud_min)$")


def case_select():
    return """SELECT c.case_id,c.status,c.created_at,c.outcome,c.closed_at,c.updated_by,gm.group_id,
        d.event_id,d.transaction_id,d.customer_ref,d.action,d.risk_score,d.reasons,
        d.feature_snapshot,d.rule_versions,d.decision_time,d.latency_ms
        FROM fraud_case c JOIN decision d USING(decision_id)
        LEFT JOIN fraud_case_group_member gm USING(case_id)"""


@app.on_event("startup")
def initialize_database():
    db = connect_db()
    try:
        if auto_resolve_eligible_cases(db):
            export_results(db, "")
    finally:
        db.close()


@app.get("/", include_in_schema=False)
def home():
    return FileResponse(WEB_DIR / "index.html")


@app.get("/api/health")
def health():
    return {"status": "ok"}


@app.get("/api/summary")
def summary():
    db = connect_db()
    try:
        status_rows = db.execute("SELECT status,COUNT(*) AS count FROM fraud_case GROUP BY status").fetchall()
        decision_rows = db.execute("SELECT action,COUNT(*) AS count FROM decision GROUP BY action").fetchall()
        model_cases = db.execute("SELECT COUNT(*) FROM fraud_case c JOIN decision d USING(decision_id) WHERE instr(d.reasons,'ML-01')>0").fetchone()[0]
        auto_resolved = db.execute("SELECT COUNT(*) FROM fraud_case WHERE status='CLOSED' AND updated_by LIKE 'ml-auto-%'").fetchone()[0]
        latest_run = db.execute("SELECT finished_at,throughput_eps,processing_p95_ms FROM processing_run WHERE finished_at IS NOT NULL ORDER BY finished_at DESC LIMIT 1").fetchone()
        series_rows = db.execute("""SELECT strftime('%Y-%m-%d %H:00',decision_time) AS bucket,COUNT(*) AS count
            FROM decision WHERE decision_time >= strftime('%Y-%m-%dT%H:%M:%fZ','now','-12 hours')
            GROUP BY bucket ORDER BY bucket""").fetchall()
        return {
            "cases": {row["status"].lower(): row["count"] for row in status_rows},
            "decisions": {row["action"].lower(): row["count"] for row in decision_rows},
            "model_cases": model_cases,
            "auto_resolved": auto_resolved,
            "latest_run": dict(latest_run) if latest_run else None,
            "decision_series": [dict(row) for row in series_rows],
        }
    finally:
        db.close()


@app.get("/api/cases")
def list_cases(status: str = Query("OPEN", pattern="^(OPEN|CLOSED|ALL)$"), q: str = "",
               sort: str = Query("risk_desc", pattern="^(risk_desc|risk_asc|newest|oldest)$"),
               limit: int = Query(250, ge=1, le=1000)):
    clauses, params = [], []
    if status != "ALL":
        clauses.append("c.status=?")
        params.append(status)
    if q.strip():
        term = f"%{q.strip()}%"
        clauses.append("(c.case_id LIKE ? OR d.customer_ref LIKE ? OR d.event_id LIKE ?)")
        params.extend([term, term, term])
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    order_by = {"risk_desc": "d.risk_score DESC,c.created_at DESC", "risk_asc": "d.risk_score ASC,c.created_at DESC",
                "newest": "c.created_at DESC,d.risk_score DESC", "oldest": "c.created_at ASC,d.risk_score DESC"}[sort]
    db = connect_db()
    try:
        rows = db.execute(case_select() + where + f" ORDER BY CASE c.status WHEN 'OPEN' THEN 0 ELSE 1 END,{order_by} LIMIT ?", (*params, limit)).fetchall()
        result = []
        for row in rows:
            item = dict(row)
            for field in ("reasons", "feature_snapshot", "rule_versions"):
                try:
                    item[field] = json.loads(item[field])
                except (TypeError, json.JSONDecodeError):
                    item[field] = {}
            result.append(item)
        return {"items": result, "count": len(result)}
    finally:
        db.close()


@app.get("/api/case-groups")
def list_case_groups(status: str = Query("OPEN", pattern="^(OPEN|CLOSED|ALL)$")):
    where = " WHERE g.status=?" if status != "ALL" else ""
    params = (status,) if status != "ALL" else ()
    db = connect_db()
    try:
        rows = db.execute("""SELECT g.group_id,g.customer_ref,g.status,g.created_at,g.outcome,
            COUNT(m.case_id) AS total_cases,
            SUM(CASE WHEN c.status='OPEN' THEN 1 ELSE 0 END) AS open_cases
            FROM fraud_case_group g JOIN fraud_case_group_member m USING(group_id)
            JOIN fraud_case c USING(case_id)""" + where + " GROUP BY g.group_id ORDER BY open_cases DESC,g.created_at DESC", params).fetchall()
        return {"items": [dict(row) for row in rows]}
    finally:
        db.close()


@app.post("/api/case-groups/{group_id}/resolve")
def resolve_case_group(group_id: str, resolution: Resolution):
    db = connect_db()
    try:
        with db:
            group = db.execute("SELECT status FROM fraud_case_group WHERE group_id=?", (group_id,)).fetchone()
            if not group:
                raise HTTPException(status_code=404, detail="Группа кейсов не найдена")
            if group["status"] != "OPEN":
                raise HTTPException(status_code=409, detail="Группа уже закрыта")
            cases = db.execute("""SELECT c.case_id FROM fraud_case_group_member m
                JOIN fraud_case c USING(case_id) WHERE m.group_id=? AND c.status='OPEN'""", (group_id,)).fetchall()
            if not cases:
                raise HTTPException(status_code=409, detail="В группе нет открытых кейсов")
            closed_at = now_iso()
            for case in cases:
                db.execute("UPDATE fraud_case SET status='CLOSED',outcome=?,closed_at=?,updated_by=? WHERE case_id=?",
                           (resolution.outcome, closed_at, resolution.actor, case["case_id"]))
                audit(db, resolution.actor, "RESOLVE_CASE_GROUP", "fraud_case", case["case_id"], resolution.outcome)
            db.execute("UPDATE fraud_case_group SET status='CLOSED',outcome=?,closed_at=?,updated_by=? WHERE group_id=?",
                       (resolution.outcome, closed_at, resolution.actor, group_id))
            audit(db, resolution.actor, "RESOLVE_CASE_GROUP", "fraud_case_group", group_id, resolution.outcome)
        export_results(db, "")
        return {"group_id": group_id, "outcome": resolution.outcome, "resolved_cases": len(cases)}
    finally:
        db.close()


@app.get("/api/cases/{case_id}")
def get_case(case_id: str, actor: str = Query("analyst", min_length=1, max_length=80)):
    db = connect_db()
    try:
        row = db.execute(case_select() + " WHERE c.case_id=?", (case_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Кейс не найден")
        with db:
            audit(db, actor, "ACCESS_CASE", "fraud_case", case_id)
        result = dict(row)
        for field in ("reasons", "feature_snapshot", "rule_versions"):
            result[field] = json.loads(result[field])
        export_results(db, "")
        return result
    finally:
        db.close()


@app.post("/api/cases/{case_id}/resolve")
def resolve_case(case_id: str, resolution: Resolution):
    db = connect_db()
    try:
        with db:
            row = db.execute("SELECT status FROM fraud_case WHERE case_id=?", (case_id,)).fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="Кейс не найден")
            if row["status"] != "OPEN":
                raise HTTPException(status_code=409, detail="Кейс уже закрыт")
            db.execute("UPDATE fraud_case SET status='CLOSED',outcome=?,closed_at=?,updated_by=? WHERE case_id=?",
                       (resolution.outcome, now_iso(), resolution.actor, case_id))
            audit(db, resolution.actor, "RESOLVE_CASE", "fraud_case", case_id)
            refresh_case_group_status(db, case_id)
        export_results(db, "")
        return {"status": "CLOSED", "outcome": resolution.outcome}
    finally:
        db.close()


@app.get("/api/rules")
def list_rules():
    db = connect_db()
    try:
        return {"items": [dict(row) | {"config": json.loads(row["config_json"])} for row in db.execute("SELECT * FROM rule_config ORDER BY rule_id")]}
    finally:
        db.close()


@app.post("/api/rules/{rule_id}")
def change_rule(rule_id: str, change: RuleChange):
    keys = {"R-01": "threshold_minor", "R-02": "velocity_limit", "R-03": "amount_window_minor"}
    if rule_id not in keys:
        if rule_id != "ML-01":
            raise HTTPException(status_code=404, detail="Это правило нельзя изменить из интерфейса")
        key = change.setting
    else:
        if change.setting != "review_probability":
            raise HTTPException(status_code=422, detail="Настройка доступна только для ML-01")
        key = keys[rule_id]
    if rule_id != "ML-01" and change.value < 1:
        raise HTTPException(status_code=422, detail="Порог должен быть положительным")
    if key == "review_probability" and change.value < 1:
        raise HTTPException(status_code=422, detail="Порог review_probability должен быть от 1 до 100")
    if key in {"review_probability", "auto_legitimate_max", "auto_fraud_min"} and change.value > 100:
        raise HTTPException(status_code=422, detail="Пороги ML-01 задаются от 0 до 100")
    db = connect_db()
    try:
        with db:
            row = db.execute("SELECT version,config_json FROM rule_config WHERE rule_id=?", (rule_id,)).fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="Правило не найдено")
            major, minor, patch = (int(part) for part in row["version"].split("."))
            version = f"{major}.{minor}.{patch + 1}"
            config = json.loads(row["config_json"])
            config[key] = change.value
            if rule_id == "ML-01" and config["auto_legitimate_max"] >= config["auto_fraud_min"]:
                raise HTTPException(status_code=422, detail="Порог LEGITIMATE должен быть ниже порога FRAUD")
            config["version"] = version
            db.execute("UPDATE rule_config SET version=?,config_json=?,changed_at=? WHERE rule_id=?",
                       (version, json.dumps(config, ensure_ascii=False), now_iso(), rule_id))
            audit(db, change.actor, "CHANGE_RULE", "rule_config", rule_id)
        auto_resolved = auto_resolve_eligible_cases(db) if rule_id == "ML-01" else 0
        export_results(db, "")
        return {"rule_id": rule_id, "version": version, "config": config, "auto_resolved_cases": auto_resolved}
    finally:
        db.close()
