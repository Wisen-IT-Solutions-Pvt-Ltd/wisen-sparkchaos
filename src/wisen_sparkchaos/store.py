"""SQLite history: experiments, transitions, evidence, plans, approvals, cleanup journal and audit trail."""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import threading
import time
import zipfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from .exceptions import ChaosError, CleanupRequired, ConfigurationError, PlanError
from .models import TERMINAL, CleanupAction, Evidence, Phase
from .utils import canonical, fingerprint, utc_now

MIGRATIONS = [
    """
    CREATE TABLE experiments(
        id TEXT PRIMARY KEY, name TEXT NOT NULL, campaign_id TEXT, environment TEXT, phase TEXT NOT NULL,
        verdict TEXT, created_at TEXT NOT NULL, heartbeat REAL, pid INTEGER, tags TEXT NOT NULL DEFAULT '[]',
        note TEXT NOT NULL DEFAULT '', result TEXT);
    CREATE INDEX idx_exp_name ON experiments(name, created_at);
    CREATE INDEX idx_exp_campaign ON experiments(campaign_id);
    CREATE TABLE transitions(experiment_id TEXT, seq INTEGER, phase TEXT, at TEXT, reason TEXT,
        PRIMARY KEY(experiment_id, seq));
    CREATE TABLE evidence(id TEXT PRIMARY KEY, experiment_id TEXT, source_type TEXT, component TEXT, data TEXT);
    CREATE INDEX idx_ev_exp ON evidence(experiment_id);
    CREATE TABLE plans(id TEXT PRIMARY KEY, fingerprint TEXT, expires REAL, used INTEGER DEFAULT 0, data TEXT);
    CREATE TABLE actions(id TEXT PRIMARY KEY, experiment_id TEXT, verified INTEGER, data TEXT);
    CREATE INDEX idx_act_exp ON actions(experiment_id);
    CREATE TABLE campaigns(id TEXT PRIMARY KEY, name TEXT, created_at TEXT, data TEXT);
    CREATE TABLE baselines(name TEXT PRIMARY KEY, experiment_id TEXT);
    CREATE TABLE audit(seq INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT, event TEXT, subject TEXT, detail TEXT);
    """,
]
STALE_SECONDS = 30
EXPORT_FORMAT = "wisen-sparkchaos-export/1"
MAX_IMPORT_BYTES = 200_000_000


class Store:
    """One directory: ``chaos.db`` plus ``runs/`` for temporary files and ``abort/`` for stop requests."""

    def __init__(self, root: str | Path = ".sparkchaos") -> None:
        self.root = Path(root).resolve()
        self.runs = self.root / "runs"
        self.abort_dir = self.root / "abort"
        for d in (self.runs, self.abort_dir):
            d.mkdir(parents=True, exist_ok=True)
        self.path = self.root / "chaos.db"
        self._lock = threading.RLock()
        self._db = sqlite3.connect(self.path, timeout=30, check_same_thread=False, isolation_level=None)
        self._db.row_factory = sqlite3.Row
        with self._tx() as db:
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if version > len(MIGRATIONS):
                raise ChaosError(f"{self.path} was written by a newer version of wisen-sparkchaos")
            for i in range(version, len(MIGRATIONS)):
                for statement in MIGRATIONS[i].split(";"):
                    if statement.strip():
                        db.execute(statement)
                db.execute(f"PRAGMA user_version = {i + 1}")

    def close(self) -> None:
        with self._lock:
            self._db.close()

    @contextmanager
    def _tx(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                yield self._db
            except BaseException:
                self._db.execute("ROLLBACK")
                raise
            self._db.execute("COMMIT")

    def _all(self, sql: str, args: tuple[Any, ...] = ()) -> list[sqlite3.Row]:
        with self._lock:
            return self._db.execute(sql, args).fetchall()

    # experiment lifecycle ---------------------------------------------------------------------------
    def begin(self, exp_id: str, name: str, environment: str, tags: list[str], campaign: str | None) -> None:
        """Claim the store for one experiment. Refuses while another runs or while cleanup is open."""
        self.recover_stale()
        with self._tx() as db:
            for row in db.execute("SELECT id, phase FROM experiments").fetchall():
                if row["phase"] == Phase.CLEANUP_REQUIRED.value:
                    raise CleanupRequired(
                        f"experiment {row['id']} left cleanup actions open; run `sparkchaos experiments cleanup {row['id']}`"
                    )
                if row["phase"] not in {p.value for p in TERMINAL}:
                    raise ChaosError(f"experiment {row['id']} is still running in this store ({row['phase']})")
            db.execute(
                "INSERT INTO experiments(id,name,campaign_id,environment,phase,created_at,heartbeat,pid,tags)"
                " VALUES(?,?,?,?,?,?,?,?,?)",
                (exp_id, name, campaign, environment, Phase.CREATED.value, utc_now(), time.time(), os.getpid(), json.dumps(tags)),
            )

    def recover_stale(self) -> list[str]:
        """Close experiments whose controller stopped responding; open cleanup keeps the store blocked."""
        found = []
        done = tuple(p.value for p in TERMINAL)
        rows = self._all("SELECT id, heartbeat FROM experiments WHERE phase NOT IN (?,?,?,?)", done)
        for row in rows:
            if time.time() - (row["heartbeat"] or 0) > STALE_SECONDS:
                open_actions = [a for a in self.actions(row["id"]) if not a.verified]
                phase = Phase.CLEANUP_REQUIRED if open_actions else Phase.FAILED
                self.transition(row["id"], phase, "the controlling process stopped before the experiment ended")
                found.append(row["id"])
        return found

    def heartbeat(self, exp_id: str) -> None:
        with self._tx() as db:
            db.execute("UPDATE experiments SET heartbeat=? WHERE id=?", (time.time(), exp_id))

    def transition(self, exp_id: str, phase: Phase, reason: str = "") -> str:
        at = utc_now()
        with self._tx() as db:
            n = db.execute("SELECT COUNT(*) FROM transitions WHERE experiment_id=?", (exp_id,)).fetchone()[0]
            db.execute("INSERT INTO transitions VALUES(?,?,?,?,?)", (exp_id, n, phase.value, at, reason))
            db.execute("UPDATE experiments SET phase=?, heartbeat=? WHERE id=?", (phase.value, time.time(), exp_id))
        return at

    def finish(self, exp_id: str, verdict: str, result: dict[str, Any], evidence: list[Evidence]) -> None:
        with self._tx() as db:
            db.execute("UPDATE experiments SET verdict=?, result=? WHERE id=?", (verdict, json.dumps(result), exp_id))
            db.executemany(
                "INSERT OR REPLACE INTO evidence VALUES(?,?,?,?,?)",
                [(e.id, e.experiment_id, e.source_type.value, e.component, e.model_dump_json()) for e in evidence],
            )

    def result(self, exp_id: str) -> dict[str, Any]:
        rows = self._all("SELECT id, phase, result FROM experiments WHERE id=?", (self.resolve(exp_id),))
        if not rows[0]["result"]:
            raise ChaosError(f"experiment {rows[0]['id']} has no stored result (phase: {rows[0]['phase']})")
        data: dict[str, Any] = json.loads(rows[0]["result"])
        return data

    def resolve(self, ref: str) -> str:
        """Accept an identifier, a unique prefix, a named baseline or an experiment name (its latest run)."""
        rows = self._all("SELECT id FROM experiments WHERE id=?", (ref,))
        rows = rows or self._all("SELECT experiment_id AS id FROM baselines WHERE name=?", (ref,))
        rows = rows or self._all("SELECT id FROM experiments WHERE name=? ORDER BY created_at DESC LIMIT 1", (ref,))
        if not rows and len(ref) >= 6:
            rows = self._all("SELECT id FROM experiments WHERE substr(id,1,?)=?", (len(ref), ref))
        if len(rows) != 1:
            raise ChaosError(f"no single experiment matches {ref!r}")
        return str(rows[0]["id"])

    def history(
        self, *, name: str | None = None, verdict: str | None = None, tag: str | None = None, campaign: str | None = None,
        text: str | None = None, limit: int = 50, offset: int = 0,
    ) -> list[dict[str, Any]]:  # fmt: skip
        """Newest first. ``text`` searches names, notes and stored results."""
        where, args = ["1=1"], []
        for column, value in (("name", name), ("verdict", verdict), ("campaign_id", campaign)):
            if value is not None:
                where.append(f"{column}=?")
                args.append(value)
        if tag is not None:
            where.append("EXISTS(SELECT 1 FROM json_each(tags) WHERE value=?)")
            args.append(tag)
        if text:
            where.append("(instr(lower(name),?) OR instr(lower(note),?) OR instr(lower(coalesce(result,'')),?))")
            args += [text.lower()] * 3
        sql = (
            "SELECT id,name,campaign_id,environment,phase,verdict,created_at,tags,note FROM experiments WHERE "  # nosec B608
            + " AND ".join(where)
            + " ORDER BY created_at DESC, rowid DESC LIMIT ? OFFSET ?"
        )
        rows = self._all(sql, (*args, max(1, min(limit, 1000)), max(0, offset)))
        return [{**dict(r), "tags": json.loads(r["tags"])} for r in rows]

    def status(self, exp_id: str) -> dict[str, Any]:
        eid = self.resolve(exp_id)
        row = dict(
            self._all("SELECT id,name,environment,phase,verdict,created_at,note,tags FROM experiments WHERE id=?", (eid,))[0]
        )
        row["tags"] = json.loads(row["tags"])
        row["transitions"] = [
            dict(t) for t in self._all("SELECT phase,at,reason FROM transitions WHERE experiment_id=? ORDER BY seq", (eid,))
        ]
        row["open_cleanup"] = [f"{a.kind}: {a.target}" for a in self.actions(eid) if not a.verified]
        return row

    def annotate(self, exp_id: str, note: str | None = None, tags: list[str] | None = None) -> None:
        eid = self.resolve(exp_id)
        with self._tx() as db:
            if note is not None:
                db.execute("UPDATE experiments SET note=? WHERE id=?", (note, eid))
            if tags is not None:
                db.execute("UPDATE experiments SET tags=? WHERE id=?", (json.dumps(sorted(set(tags))), eid))

    def set_baseline(self, name: str, exp_id: str) -> None:
        eid = self.resolve(exp_id)
        with self._tx() as db:
            db.execute("INSERT OR REPLACE INTO baselines VALUES(?,?)", (name, eid))

    def evidence(self, exp_id: str, text: str = "", limit: int = 500) -> list[Evidence]:
        rows = self._all(
            "SELECT data FROM evidence WHERE experiment_id=? AND instr(lower(data),?) ORDER BY rowid LIMIT ?",
            (self.resolve(exp_id), text.lower(), limit),
        )
        return [Evidence.model_validate_json(r["data"]) for r in rows]

    # abort and cleanup ------------------------------------------------------------------------------
    def abort_file(self, exp_id: str) -> Path:
        return self.abort_dir / exp_id

    def request_abort(self, exp_id: str, reason: str) -> bool:
        """Ask the controlling process to stop. False when the experiment already ended."""
        eid = self.resolve(exp_id)
        self.audit("abort_requested", eid, reason)
        if Phase(self.status(eid)["phase"]) in TERMINAL:
            return False
        self.abort_file(eid).write_text(reason or "abort requested", encoding="utf-8")
        return True

    def save_action(self, exp_id: str, action: CleanupAction) -> None:
        with self._tx() as db:
            db.execute(
                "INSERT OR REPLACE INTO actions VALUES(?,?,?,?)",
                (action.id, exp_id, int(action.verified), action.model_dump_json()),
            )

    def actions(self, exp_id: str) -> list[CleanupAction]:
        rows = self._all("SELECT data FROM actions WHERE experiment_id=? ORDER BY rowid", (exp_id,))
        return [CleanupAction.model_validate_json(r["data"]) for r in rows]

    # plans, campaigns, audit ------------------------------------------------------------------------
    def save_plan(self, plan_id: str, digest: str, expires: float, data: dict[str, Any]) -> None:
        with self._tx() as db:
            db.execute("INSERT INTO plans VALUES(?,?,?,0,?)", (plan_id, digest, expires, json.dumps(data)))

    def plan(self, plan_id: str) -> dict[str, Any]:
        rows = self._all("SELECT * FROM plans WHERE id=?", (plan_id,))
        if not rows:
            raise PlanError(f"no plan {plan_id!r} in {self.root}")
        return {**dict(rows[0]), "data": json.loads(rows[0]["data"])}

    def use_plan(self, plan_id: str) -> None:
        """Consume a plan. Each approval covers one execution."""
        with self._tx() as db:
            changed = db.execute("UPDATE plans SET used=1 WHERE id=? AND used=0", (plan_id,)).rowcount
        if changed != 1:
            raise PlanError(f"plan {plan_id} is unknown or was already executed; create a new plan")

    def save_campaign(self, campaign_id: str, name: str, data: dict[str, Any]) -> None:
        with self._tx() as db:
            db.execute("INSERT OR REPLACE INTO campaigns VALUES(?,?,?,?)", (campaign_id, name, utc_now(), json.dumps(data)))

    def campaign(self, ref: str) -> dict[str, Any]:
        rows = self._all("SELECT * FROM campaigns WHERE id=? OR name=? ORDER BY created_at DESC LIMIT 1", (ref, ref))
        if not rows:
            raise ChaosError(f"no campaign {ref!r}")
        return {**dict(rows[0]), "data": json.loads(rows[0]["data"])}

    def campaigns(self) -> list[dict[str, Any]]:
        return [dict(r) for r in self._all("SELECT id,name,created_at FROM campaigns ORDER BY created_at DESC")]

    def audit(self, event: str, subject: str, detail: str = "") -> None:
        with self._tx() as db:
            db.execute("INSERT INTO audit(at,event,subject,detail) VALUES(?,?,?,?)", (utc_now(), event, subject, detail[:2000]))

    def audit_log(self, limit: int = 200) -> list[dict[str, Any]]:
        return [dict(r) for r in self._all("SELECT at,event,subject,detail FROM audit ORDER BY seq DESC LIMIT ?", (limit,))]

    # maintenance ------------------------------------------------------------------------------------
    def backup(self, path: str | Path) -> Path:
        out = Path(path)
        with self._lock, sqlite3.connect(out) as target:
            self._db.backup(target)
        target.close()
        return out

    def prune(self, keep_days: float) -> int:
        """Delete finished experiments older than ``keep_days``. Baselines and open cleanups are kept."""
        cutoff = time.time() - keep_days * 86_400
        with self._tx() as db:
            ids = [
                r["id"]
                for r in db.execute(
                    "SELECT id FROM experiments WHERE phase IN ('completed','failed','aborted') AND heartbeat < ?"
                    " AND id NOT IN (SELECT experiment_id FROM baselines)",
                    (cutoff,),
                )
            ]
            for eid in ids:
                db.execute("DELETE FROM transitions WHERE experiment_id=?", (eid,))
                db.execute("DELETE FROM evidence WHERE experiment_id=?", (eid,))
                db.execute("DELETE FROM actions WHERE experiment_id=?", (eid,))
                db.execute("DELETE FROM experiments WHERE id=?", (eid,))
        for eid in ids:
            shutil.rmtree(self.runs / eid, ignore_errors=True)
        return len(ids)

    def export(self, path: str | Path, exp_ids: list[str]) -> Path:
        """Write results and evidence to a zip with checksums."""
        files: dict[str, str] = {}
        for ref in exp_ids:
            eid = self.resolve(ref)
            files[f"{eid}.json"] = canonical(
                {"result": self.result(eid), "evidence": [e.model_dump(mode="json") for e in self.evidence(eid, limit=100_000)]}
            )
        manifest = {"format": EXPORT_FORMAT, "sha256": {n: fingerprint(json.loads(t)) for n, t in files.items()}}
        out = Path(path)
        with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("manifest.json", canonical(manifest))
            for name, text in files.items():
                zf.writestr(name, text)
        return out

    def import_bundle(self, path: str | Path) -> list[str]:
        """Read an export for comparison. Entries are parsed in memory; nothing is extracted or executed."""
        from .results import ExperimentResult

        imported = []
        try:
            with zipfile.ZipFile(path) as zf:
                if sum(i.file_size for i in zf.infolist()) > MAX_IMPORT_BYTES:
                    raise ConfigurationError("the bundle is too large")
                manifest = json.loads(zf.read("manifest.json"))
                if manifest.get("format") != EXPORT_FORMAT:
                    raise ConfigurationError("not a wisen-sparkchaos export")
                for name, digest in manifest["sha256"].items():
                    data = json.loads(zf.read(name))
                    if fingerprint(data) != digest:
                        raise ConfigurationError(f"{name} does not match its checksum")
                    result = ExperimentResult.model_validate(data["result"])
                    evidence = [Evidence.model_validate(e) for e in data["evidence"]]
                    if any(e.experiment_id != result.id for e in evidence):
                        raise ConfigurationError(f"{name} contains evidence of another experiment")
                    self._insert_imported(result, evidence)
                    imported.append(result.id)
        except (zipfile.BadZipFile, KeyError, OSError, ValueError) as exc:
            raise ConfigurationError(f"cannot import {path}: {exc}") from exc
        return imported

    def _insert_imported(self, result: Any, evidence: list[Evidence]) -> None:
        with self._tx() as db:
            if db.execute("SELECT 1 FROM experiments WHERE id=?", (result.id,)).fetchone():
                raise ConfigurationError(f"experiment {result.id} already exists in this store")
            # Imported runs are history: an open cleanup on another machine must not block this store.
            phase = result.phase if result.phase in (Phase.COMPLETED, Phase.FAILED, Phase.ABORTED) else Phase.FAILED
            db.execute(
                "INSERT INTO experiments(id,name,environment,phase,verdict,created_at,heartbeat,tags,note,result)"
                " VALUES(?,?,?,?,?,?,?,?,?,?)",
                (result.id, result.name, result.environment.name, phase.value, result.verdict.value, result.started_at,
                 time.time(), json.dumps(sorted({*result.tags, "imported"})), "", result.model_dump_json()),
            )  # fmt: skip
            db.executemany(
                "INSERT INTO evidence VALUES(?,?,?,?,?)",
                [(e.id, e.experiment_id, e.source_type.value, e.component, e.model_dump_json()) for e in evidence],
            )
