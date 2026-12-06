"""SQLite WAL state persistence and atomic JSON export for live room reranking."""

from __future__ import annotations

import json
import os
import sqlite3
import tempfile
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator


DEFAULT_POLICY_REL_PATH = Path("configs/live_rerank_policy.json")


def atomic_write_json(target_path: str | Path, payload: dict[str, Any]) -> Path:
    """Persist JSON via same-directory temporary file and os.replace."""
    dest = Path(target_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{dest.stem}_",
        suffix=".tmp",
        dir=str(dest.parent),
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, dest)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
    return dest


def load_rerank_policy(policy_path: str | Path | None = None) -> dict[str, Any]:
    """Load reranking thresholds and weights from JSON config."""
    candidates: list[Path] = []
    if policy_path is not None:
        candidates.append(Path(policy_path))
    env_path = os.environ.get("LIVE_RERANK_POLICY_PATH")
    if env_path:
        candidates.append(Path(env_path))
    repo_root = Path(__file__).resolve().parents[3]
    candidates.append(repo_root / DEFAULT_POLICY_REL_PATH)
    candidates.append(Path.cwd() / DEFAULT_POLICY_REL_PATH)
    for path in candidates:
        if path.is_file():
            return json.loads(path.read_text(encoding="utf-8"))
    raise FileNotFoundError(
        f"Unable to locate live rerank policy JSON in {[str(p) for p in candidates]}"
    )


class LiveSlateDatabase:
    """Thread-safe SQLite WAL repository shared across stateful rerank modules."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self._is_memory = str(db_path) == ":memory:"
        self.db_path = ":memory:" if self._is_memory else str(Path(db_path))
        if not self._is_memory:
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._shared_conn: sqlite3.Connection | None = None
        if self._is_memory:
            self._shared_conn = self._open_connection()
        self._init_schema()

    def _open_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        if not self._is_memory:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("PRAGMA synchronous = NORMAL")
        return conn

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Provide an atomic SQLite transaction context."""
        if self._shared_conn is not None:
            conn = self._shared_conn
            try:
                yield conn
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            return
        conn = self._open_connection()
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self.transaction() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS freshness_epochs (
                    room_id TEXT PRIMARY KEY,
                    host_id TEXT NOT NULL,
                    stream_start_ts INTEGER NOT NULL,
                    last_request_ts INTEGER NOT NULL,
                    freshness_factor REAL NOT NULL,
                    valid_deal_count INTEGER NOT NULL,
                    leaked_future_events INTEGER NOT NULL,
                    epoch_version INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS host_exposure_windows (
                    exposure_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    host_id TEXT NOT NULL,
                    viewer_id TEXT NOT NULL,
                    room_id TEXT NOT NULL,
                    exposed_ts INTEGER NOT NULL,
                    window_start_ts INTEGER NOT NULL,
                    window_end_ts INTEGER NOT NULL,
                    window_version INTEGER NOT NULL,
                    slate_id TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_host_exp_lookup
                    ON host_exposure_windows (host_id, viewer_id, exposed_ts);

                CREATE TABLE IF NOT EXISTS newcomer_quota_ledgers (
                    plan_id TEXT NOT NULL,
                    bucket_key TEXT NOT NULL,
                    allocated_slots INTEGER NOT NULL,
                    consumed_slots INTEGER NOT NULL,
                    remaining_slots INTEGER NOT NULL,
                    quota_version INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL,
                    PRIMARY KEY (plan_id, bucket_key)
                );

                CREATE TABLE IF NOT EXISTS slate_commit_records (
                    slate_id TEXT PRIMARY KEY,
                    request_id TEXT NOT NULL,
                    viewer_id TEXT NOT NULL,
                    request_ts INTEGER NOT NULL,
                    plan_id TEXT NOT NULL,
                    freshness_epoch_max INTEGER NOT NULL,
                    host_window_version INTEGER NOT NULL,
                    quota_version INTEGER NOT NULL,
                    slate_size INTEGER NOT NULL,
                    newcomer_slots_filled INTEGER NOT NULL,
                    conservation_passed INTEGER NOT NULL,
                    digest_sha256 TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_at INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS stream_session_registry (
                    session_id TEXT PRIMARY KEY,
                    host_id TEXT NOT NULL,
                    category TEXT NOT NULL,
                    subcategory TEXT NOT NULL DEFAULT '',
                    first_segment_id TEXT NOT NULL,
                    first_room_id TEXT NOT NULL,
                    session_start_ts INTEGER NOT NULL,
                    last_segment_id TEXT NOT NULL,
                    last_room_id TEXT NOT NULL,
                    last_segment_start_ts INTEGER NOT NULL,
                    last_seen_ts INTEGER NOT NULL,
                    segment_count INTEGER NOT NULL,
                    rule_version TEXT NOT NULL,
                    created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_session_registry_host
                    ON stream_session_registry (host_id, updated_at);

                CREATE TABLE IF NOT EXISTS stream_session_segments (
                    report_id TEXT PRIMARY KEY,
                    segment_id TEXT NOT NULL UNIQUE,
                    session_id TEXT NOT NULL,
                    host_id TEXT NOT NULL,
                    room_id TEXT NOT NULL,
                    category TEXT NOT NULL,
                    subcategory TEXT NOT NULL DEFAULT '',
                    segment_start_ts INTEGER NOT NULL,
                    reported_ts INTEGER NOT NULL,
                    gap_seconds INTEGER,
                    event_kind TEXT NOT NULL,
                    attribution TEXT NOT NULL,
                    boundary_reason TEXT NOT NULL,
                    settled_slate_id TEXT,
                    decision_json TEXT NOT NULL,
                    created_at INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_session_segment_host
                    ON stream_session_segments (host_id, reported_ts);
                CREATE INDEX IF NOT EXISTS idx_session_segment_session
                    ON stream_session_segments (session_id);

                CREATE TABLE IF NOT EXISTS session_quota_settlements (
                    session_id TEXT NOT NULL,
                    host_id TEXT NOT NULL,
                    bucket_key TEXT NOT NULL,
                    slots INTEGER NOT NULL,
                    slate_id TEXT NOT NULL,
                    plan_id TEXT NOT NULL,
                    created_at INTEGER NOT NULL,
                    PRIMARY KEY (session_id, host_id, bucket_key)
                );

                CREATE TABLE IF NOT EXISTS slate_idempotency_keys (
                    idempotency_key TEXT PRIMARY KEY,
                    slate_id TEXT NOT NULL,
                    request_fingerprint TEXT NOT NULL DEFAULT '',
                    created_at INTEGER NOT NULL
                );
                """
            )
            # Hard dedup guard for identical committed exposure impressions. The index is
            # optional on legacy databases that may already contain duplicate operational
            # rows (CREATE UNIQUE INDEX then raises IntegrityError); in that case
            # application-layer idempotency still guarantees correctness.
            try:
                conn.execute(
                    """
                    CREATE UNIQUE INDEX IF NOT EXISTS ux_host_exposure_dedup
                    ON host_exposure_windows (host_id, viewer_id, room_id, exposed_ts)
                    """
                )
            except sqlite3.DatabaseError:
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_host_exp_lookup "
                    "ON host_exposure_windows (host_id, viewer_id, exposed_ts)"
                )

    def upsert_freshness_epoch(
        self,
        room_id: str,
        host_id: str,
        stream_start_ts: int,
        last_request_ts: int,
        freshness_factor: float,
        valid_deal_count: int,
        leaked_future_events: int,
        updated_at: int,
    ) -> int:
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT epoch_version FROM freshness_epochs WHERE room_id = ?",
                (room_id,),
            ).fetchone()
            next_version = 1 if row is None else int(row["epoch_version"]) + 1
            conn.execute(
                """
                INSERT INTO freshness_epochs (
                    room_id, host_id, stream_start_ts, last_request_ts,
                    freshness_factor, valid_deal_count, leaked_future_events,
                    epoch_version, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(room_id) DO UPDATE SET
                    host_id = excluded.host_id,
                    stream_start_ts = excluded.stream_start_ts,
                    last_request_ts = excluded.last_request_ts,
                    freshness_factor = excluded.freshness_factor,
                    valid_deal_count = excluded.valid_deal_count,
                    leaked_future_events = excluded.leaked_future_events,
                    epoch_version = excluded.epoch_version,
                    updated_at = excluded.updated_at
                """,
                (
                    room_id,
                    host_id,
                    stream_start_ts,
                    last_request_ts,
                    freshness_factor,
                    valid_deal_count,
                    leaked_future_events,
                    next_version,
                    updated_at,
                ),
            )
            return next_version

    def fetch_freshness_epochs(self, room_ids: list[str] | None = None) -> list[dict[str, Any]]:
        with self.transaction() as conn:
            if room_ids:
                placeholders = ",".join("?" for _ in room_ids)
                rows = conn.execute(
                    f"SELECT * FROM freshness_epochs WHERE room_id IN ({placeholders}) ORDER BY room_id",
                    tuple(room_ids),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM freshness_epochs ORDER BY room_id"
                ).fetchall()
            return [dict(r) for r in rows]

    def insert_host_exposures(self, records: list[dict[str, Any]]) -> int:
        if not records:
            return self.max_host_window_version()
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT COALESCE(MAX(window_version), 0) AS ver FROM host_exposure_windows"
            ).fetchone()
            next_version = int(row["ver"]) + 1
            for rec in records:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO host_exposure_windows (
                        host_id, viewer_id, room_id, exposed_ts,
                        window_start_ts, window_end_ts, window_version, slate_id
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        rec["host_id"],
                        rec["viewer_id"],
                        rec["room_id"],
                        int(rec["exposed_ts"]),
                        int(rec["window_start_ts"]),
                        int(rec["window_end_ts"]),
                        next_version,
                        rec["slate_id"],
                    ),
                )
            return next_version

    def max_host_window_version(self) -> int:
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT COALESCE(MAX(window_version), 0) AS ver FROM host_exposure_windows"
            ).fetchone()
            return int(row["ver"])

    def query_host_exposures(
        self,
        viewer_id: str,
        host_id: str | None = None,
    ) -> list[dict[str, Any]]:
        with self.transaction() as conn:
            if host_id is not None:
                rows = conn.execute(
                    """
                    SELECT * FROM host_exposure_windows
                    WHERE viewer_id = ? AND host_id = ?
                    ORDER BY exposed_ts ASC, exposure_id ASC
                    """,
                    (viewer_id, host_id),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT * FROM host_exposure_windows
                    WHERE viewer_id = ?
                    ORDER BY exposed_ts ASC, exposure_id ASC
                    """,
                    (viewer_id,),
                ).fetchall()
            return [dict(r) for r in rows]

    def save_quota_plan(
        self,
        plan_id: str,
        bucket_allocations: dict[str, int],
        updated_at: int,
    ) -> int:
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT COALESCE(MAX(quota_version), 0) AS ver FROM newcomer_quota_ledgers WHERE plan_id = ?",
                (plan_id,),
            ).fetchone()
            next_version = int(row["ver"]) + 1
            for bucket_key, allocated in sorted(bucket_allocations.items()):
                existing = conn.execute(
                    "SELECT consumed_slots FROM newcomer_quota_ledgers WHERE plan_id = ? AND bucket_key = ?",
                    (plan_id, bucket_key),
                ).fetchone()
                consumed = int(existing["consumed_slots"]) if existing else 0
                remaining = max(0, int(allocated) - consumed)
                conn.execute(
                    """
                    INSERT INTO newcomer_quota_ledgers (
                        plan_id, bucket_key, allocated_slots, consumed_slots,
                        remaining_slots, quota_version, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(plan_id, bucket_key) DO UPDATE SET
                        allocated_slots = excluded.allocated_slots,
                        remaining_slots = excluded.remaining_slots,
                        quota_version = excluded.quota_version,
                        updated_at = excluded.updated_at
                    """,
                    (plan_id, bucket_key, int(allocated), consumed, remaining, next_version, updated_at),
                )
            return next_version

    def decrement_quota_buckets(
        self,
        plan_id: str,
        usage_by_bucket: dict[str, int],
        updated_at: int,
    ) -> tuple[int, dict[str, dict[str, int]]]:
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT COALESCE(MAX(quota_version), 0) AS ver FROM newcomer_quota_ledgers WHERE plan_id = ?",
                (plan_id,),
            ).fetchone()
            next_version = int(row["ver"]) + 1
            snapshot: dict[str, dict[str, int]] = {}
            for bucket_key, delta in sorted(usage_by_bucket.items()):
                if delta < 0:
                    raise ValueError(f"Negative quota decrement for bucket {bucket_key}: {delta}")
                cur = conn.execute(
                    "SELECT allocated_slots, consumed_slots, remaining_slots FROM newcomer_quota_ledgers WHERE plan_id = ? AND bucket_key = ?",
                    (plan_id, bucket_key),
                ).fetchone()
                if cur is None:
                    raise KeyError(f"Unknown newcomer quota bucket: {plan_id}/{bucket_key}")
                remaining = int(cur["remaining_slots"])
                if delta > remaining:
                    raise ValueError(
                        f"Quota overrun on {plan_id}/{bucket_key}: requested={delta}, remaining={remaining}"
                    )
                new_consumed = int(cur["consumed_slots"]) + delta
                new_remaining = remaining - delta
                conn.execute(
                    """
                    UPDATE newcomer_quota_ledgers
                    SET consumed_slots = ?, remaining_slots = ?, quota_version = ?, updated_at = ?
                    WHERE plan_id = ? AND bucket_key = ?
                    """,
                    (new_consumed, new_remaining, next_version, updated_at, plan_id, bucket_key),
                )
                snapshot[bucket_key] = {
                    "allocated_slots": int(cur["allocated_slots"]),
                    "consumed_slots": new_consumed,
                    "remaining_slots": new_remaining,
                }
            all_rows = conn.execute(
                "SELECT bucket_key, allocated_slots, consumed_slots, remaining_slots FROM newcomer_quota_ledgers WHERE plan_id = ? ORDER BY bucket_key",
                (plan_id,),
            ).fetchall()
            for r in all_rows:
                snapshot[str(r["bucket_key"])] = {
                    "allocated_slots": int(r["allocated_slots"]),
                    "consumed_slots": int(r["consumed_slots"]),
                    "remaining_slots": int(r["remaining_slots"]),
                }
            return next_version, snapshot

    def fetch_quota_ledger(self, plan_id: str) -> list[dict[str, Any]]:
        with self.transaction() as conn:
            rows = conn.execute(
                """
                SELECT plan_id, bucket_key, allocated_slots, consumed_slots,
                       remaining_slots, quota_version, updated_at
                FROM newcomer_quota_ledgers
                WHERE plan_id = ?
                ORDER BY bucket_key ASC
                """,
                (plan_id,),
            ).fetchall()
            return [dict(r) for r in rows]

    def insert_slate_commit(self, commit_row: dict[str, Any]) -> None:
        with self.transaction() as conn:
            conn.execute(
                """
                INSERT INTO slate_commit_records (
                    slate_id, request_id, viewer_id, request_ts, plan_id,
                    freshness_epoch_max, host_window_version, quota_version,
                    slate_size, newcomer_slots_filled, conservation_passed,
                    digest_sha256, payload_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    commit_row["slate_id"],
                    commit_row["request_id"],
                    commit_row["viewer_id"],
                    int(commit_row["request_ts"]),
                    commit_row["plan_id"],
                    int(commit_row["freshness_epoch_max"]),
                    int(commit_row["host_window_version"]),
                    int(commit_row["quota_version"]),
                    int(commit_row["slate_size"]),
                    int(commit_row["newcomer_slots_filled"]),
                    1 if commit_row["conservation_passed"] else 0,
                    commit_row["digest_sha256"],
                    json.dumps(commit_row["payload"], ensure_ascii=False, sort_keys=True),
                    int(commit_row["created_at"]),
                ),
            )

    def fetch_slate_commit(self, slate_id: str) -> dict[str, Any] | None:
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM slate_commit_records WHERE slate_id = ?",
                (slate_id,),
            ).fetchone()
            if row is None:
                return None
            item = dict(row)
            item["conservation_passed"] = bool(item["conservation_passed"])
            item["payload"] = json.loads(item.pop("payload_json"))
            return item

    def list_slate_commits(self, limit: int = 20) -> list[dict[str, Any]]:
        with self.transaction() as conn:
            rows = conn.execute(
                """
                SELECT slate_id, request_id, viewer_id, request_ts, plan_id,
                       freshness_epoch_max, host_window_version, quota_version,
                       slate_size, newcomer_slots_filled, conservation_passed,
                       digest_sha256, created_at
                FROM slate_commit_records
                ORDER BY created_at DESC, slate_id DESC
                LIMIT ?
                """,
                (int(limit),),
            ).fetchall()
            out: list[dict[str, Any]] = []
            for row in rows:
                item = dict(row)
                item["conservation_passed"] = bool(item["conservation_passed"])
                out.append(item)
            return out

    def close(self) -> None:
        if self._shared_conn is not None:
            self._shared_conn.close()
            self._shared_conn = None

    # ------------------------------------------------------------------
    # M8 session attribution registry / segment reports / settlement idempotency
    # ------------------------------------------------------------------

    def upsert_session_registry(self, row: dict[str, Any]) -> None:
        """Insert or update one logical session registry row."""
        with self.transaction() as conn:
            conn.execute(
                """
                INSERT INTO stream_session_registry (
                    session_id, host_id, category, subcategory,
                    first_segment_id, first_room_id, session_start_ts,
                    last_segment_id, last_room_id, last_segment_start_ts,
                    last_seen_ts, segment_count, rule_version,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(session_id) DO UPDATE SET
                    host_id = excluded.host_id,
                    category = excluded.category,
                    subcategory = excluded.subcategory,
                    last_segment_id = excluded.last_segment_id,
                    last_room_id = excluded.last_room_id,
                    last_segment_start_ts = excluded.last_segment_start_ts,
                    last_seen_ts = excluded.last_seen_ts,
                    segment_count = excluded.segment_count,
                    rule_version = excluded.rule_version,
                    updated_at = excluded.updated_at
                """,
                (
                    str(row["session_id"]),
                    str(row["host_id"]),
                    str(row["category"]),
                    str(row.get("subcategory", "")),
                    str(row["first_segment_id"]),
                    str(row["first_room_id"]),
                    int(row["session_start_ts"]),
                    str(row["last_segment_id"]),
                    str(row["last_room_id"]),
                    int(row["last_segment_start_ts"]),
                    int(row["last_seen_ts"]),
                    int(row["segment_count"]),
                    str(row["rule_version"]),
                    int(row["created_at"]),
                    int(row["updated_at"]),
                ),
            )

    def fetch_session_registry(self, session_id: str) -> dict[str, Any] | None:
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM stream_session_registry WHERE session_id = ?",
                (session_id,),
            ).fetchone()
            return dict(row) if row is not None else None

    def fetch_latest_session_registry_by_host(self, host_id: str) -> dict[str, Any] | None:
        """Return the most recently updated logical session for one host."""
        with self.transaction() as conn:
            row = conn.execute(
                """
                SELECT * FROM stream_session_registry
                WHERE host_id = ?
                ORDER BY updated_at DESC, session_start_ts DESC, session_id DESC
                LIMIT 1
                """,
                (host_id,),
            ).fetchone()
            return dict(row) if row is not None else None

    def insert_session_segment(self, row: dict[str, Any]) -> None:
        """Persist one adjudicated segment report (report_id is the dedup key)."""
        with self.transaction() as conn:
            conn.execute(
                """
                INSERT INTO stream_session_segments (
                    report_id, segment_id, session_id, host_id, room_id,
                    category, subcategory, segment_start_ts, reported_ts,
                    gap_seconds, event_kind, attribution, boundary_reason,
                    settled_slate_id, decision_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    str(row["report_id"]),
                    str(row["segment_id"]),
                    str(row["session_id"]),
                    str(row["host_id"]),
                    str(row["room_id"]),
                    str(row["category"]),
                    str(row.get("subcategory", "")),
                    int(row["segment_start_ts"]),
                    int(row["reported_ts"]),
                    None if row.get("gap_seconds") is None else int(row["gap_seconds"]),
                    str(row["event_kind"]),
                    str(row["attribution"]),
                    str(row["boundary_reason"]),
                    row.get("settled_slate_id"),
                    json.dumps(row["decision"], ensure_ascii=False, sort_keys=True),
                    int(row["created_at"]),
                ),
            )

    def fetch_session_segment_by_report(self, report_id: str) -> dict[str, Any] | None:
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM stream_session_segments WHERE report_id = ?",
                (report_id,),
            ).fetchone()
            return self._segment_row_to_dict(row)

    def fetch_session_segment_by_id(self, segment_id: str) -> dict[str, Any] | None:
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM stream_session_segments WHERE segment_id = ?",
                (segment_id,),
            ).fetchone()
            return self._segment_row_to_dict(row)

    def list_session_segments(self, session_id: str) -> list[dict[str, Any]]:
        with self.transaction() as conn:
            rows = conn.execute(
                """
                SELECT * FROM stream_session_segments
                WHERE session_id = ?
                ORDER BY segment_start_ts ASC, reported_ts ASC, report_id ASC
                """,
                (session_id,),
            ).fetchall()
            return [self._segment_row_to_dict(r) for r in rows]

    def link_segment_settled_slate(self, report_id: str, slate_id: str) -> None:
        with self.transaction() as conn:
            conn.execute(
                "UPDATE stream_session_segments SET settled_slate_id = ? WHERE report_id = ?",
                (slate_id, report_id),
            )

    @staticmethod
    def _segment_row_to_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
        if row is None:
            return None
        item = dict(row)
        item["decision"] = json.loads(item.pop("decision_json"))
        return item

    def insert_session_quota_settlements(self, rows: list[dict[str, Any]]) -> int:
        """Record once-per-session host quota settlements; PK makes repeats no-ops."""
        if not rows:
            return 0
        inserted = 0
        with self.transaction() as conn:
            for rec in rows:
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO session_quota_settlements (
                        session_id, host_id, bucket_key, slots, slate_id, plan_id, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        str(rec["session_id"]),
                        str(rec["host_id"]),
                        str(rec["bucket_key"]),
                        int(rec["slots"]),
                        str(rec["slate_id"]),
                        str(rec["plan_id"]),
                        int(rec["created_at"]),
                    ),
                )
                inserted += int(cur.rowcount or 0)
        return inserted

    def fetch_session_quota_settlements(
        self, session_id: str, host_id: str
    ) -> list[dict[str, Any]]:
        with self.transaction() as conn:
            rows = conn.execute(
                """
                SELECT session_id, host_id, bucket_key, slots, slate_id, plan_id, created_at
                FROM session_quota_settlements
                WHERE session_id = ? AND host_id = ?
                ORDER BY bucket_key ASC
                """,
                (session_id, host_id),
            ).fetchall()
            return [dict(r) for r in rows]

    def save_slate_idempotency_key(
        self, key: str, slate_id: str, fingerprint: str, created_at: int
    ) -> bool:
        """Insert an idempotency mapping; return True when the key was newly reserved."""
        with self.transaction() as conn:
            cur = conn.execute(
                """
                INSERT OR IGNORE INTO slate_idempotency_keys
                    (idempotency_key, slate_id, request_fingerprint, created_at)
                VALUES (?, ?, ?, ?)
                """,
                (str(key), str(slate_id), str(fingerprint), int(created_at)),
            )
            return int(cur.rowcount or 0) > 0

    def fetch_slate_idempotency_key(self, key: str) -> dict[str, Any] | None:
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM slate_idempotency_keys WHERE idempotency_key = ?",
                (key,),
            ).fetchone()
            return dict(row) if row is not None else None

    def count_host_exposure_rows(self, viewer_id: str, host_id: str) -> int:
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT COUNT(*) AS cnt FROM host_exposure_windows WHERE viewer_id = ? AND host_id = ?",
                (viewer_id, host_id),
            ).fetchone()
            return int(row["cnt"])
