"""
ProgressDB — SQLite checkpoint with WAL mode.

Multiple worker processes write concurrently via WAL. Chunks are keyed by
``(table_id, chunk_id)`` so one checkpoint DB can track multiple tables in the
same run.
"""

from __future__ import annotations

from dataclasses import dataclass
import os
import sqlite3
import time
from typing import Iterable, List, Optional, Tuple

from planner import Chunk

DDL = """
CREATE TABLE IF NOT EXISTS snapshot_chunks (
    table_id        TEXT    NOT NULL,
    chunk_id        INTEGER NOT NULL,
    partition_name  TEXT,
    partition_value TEXT,
    pk_start        INTEGER NOT NULL,
    pk_end          INTEGER NOT NULL,
    est_rows        INTEGER DEFAULT 0,
    status          TEXT    NOT NULL DEFAULT 'pending',
    rows_done       INTEGER DEFAULT 0,
    worker_id       INTEGER,
    started_at      REAL,
    finished_at     REAL,
    error           TEXT,
    PRIMARY KEY (table_id, chunk_id)
);
CREATE INDEX IF NOT EXISTS idx_snapshot_status ON snapshot_chunks(status);
CREATE INDEX IF NOT EXISTS idx_snapshot_table_status ON snapshot_chunks(table_id, status);
CREATE INDEX IF NOT EXISTS idx_snapshot_partition ON snapshot_chunks(table_id, partition_name);

CREATE TABLE IF NOT EXISTS snapshot_run_meta (
    key   TEXT PRIMARY KEY,
    value TEXT
);
"""


@dataclass(frozen=True)
class ProgressStats:
    done: int
    pending: int
    running: int
    failed: int
    total: int
    rows: int

    @property
    def remaining(self) -> int:
        return max(self.total - self.done, 0)


def format_pct(done: int, total: int) -> str:
    if total <= 0:
        return "0.000"
    if done >= total:
        return "100.000"
    pct_thousandths = done * 100_000 // total
    return f"{pct_thousandths / 1000:.3f}"


def format_eta(seconds: Optional[float]) -> str:
    if seconds is None:
        return "unknown"
    if seconds < 60:
        return "<1m"
    if seconds < 3600:
        return f"{seconds / 60:.0f}m"
    return f"{seconds / 3600:.1f}h"


class ProgressDB:
    def __init__(self, path: str):
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self.path = path
        self._setup()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=30, check_same_thread=False)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA busy_timeout=15000")
        conn.row_factory = sqlite3.Row
        return conn

    def _setup(self):
        conn = self._connect()
        conn.executescript(DDL)
        conn.commit()
        conn.close()

    def init(self, chunks: List[Chunk], table_ids: Optional[Iterable[str]] = None):
        """Replace checkpoint rows for the planned table set."""
        conn = self._connect()
        target_table_ids = sorted(set(table_ids or [c.table_id for c in chunks]))
        if target_table_ids:
            where, params = _table_filter(target_table_ids)
            conn.execute(f"DELETE FROM snapshot_chunks WHERE {where}", params)
        if chunks:
            conn.executemany(
                """
                INSERT INTO snapshot_chunks
                  (table_id, chunk_id, partition_name, partition_value,
                   pk_start, pk_end, est_rows, status)
                VALUES (?, ?, ?, ?, ?, ?, ?, 'pending')
                """,
                [
                    (
                        c.table_id,
                        c.chunk_id,
                        c.partition_name,
                        str(c.partition_value) if c.partition_value is not None else None,
                        c.pk_start,
                        c.pk_end,
                        c.est_rows,
                    )
                    for c in chunks
                ],
            )
        conn.execute(
            "INSERT OR REPLACE INTO snapshot_run_meta VALUES ('total', ?)",
            (str(len(chunks)),),
        )
        conn.execute(
            "INSERT OR REPLACE INTO snapshot_run_meta VALUES ('started_at', ?)",
            (str(time.time()),),
        )
        conn.commit()
        conn.close()

    def pending_chunks(self, table_ids: Optional[Iterable[str]] = None) -> List[Chunk]:
        conn = self._connect()
        where = "status IN ('pending', 'failed')"
        params: List[str] = []
        if table_ids:
            table_where, table_params = _table_filter(table_ids)
            where = f"{where} AND {table_where}"
            params.extend(table_params)
        rows = conn.execute(
            f"""SELECT table_id, chunk_id, partition_name, partition_value,
                       pk_start, pk_end, est_rows
                FROM snapshot_chunks
                WHERE {where}
                ORDER BY table_id, partition_name, pk_start""",
            params,
        ).fetchall()
        conn.close()
        return [
            Chunk(
                r["table_id"],
                r["chunk_id"],
                r["partition_name"],
                r["partition_value"],
                r["pk_start"],
                r["pk_end"],
                r["est_rows"],
            )
            for r in rows
        ]

    def claim(self, table_id: str, chunk_id: int, worker_id: int) -> bool:
        """Atomically claim a chunk for a worker. Returns True if claimed."""
        conn = self._connect()
        try:
            cur = conn.execute(
                """UPDATE snapshot_chunks
                   SET status='running', worker_id=?, started_at=?
                   WHERE table_id=? AND chunk_id=?
                     AND status IN ('pending','failed')""",
                (worker_id, time.time(), table_id, chunk_id),
            )
            conn.commit()
            return cur.rowcount == 1
        finally:
            conn.close()

    def mark_done(self, table_id: str, chunk_id: int, rows: int):
        conn = self._connect()
        conn.execute(
            """UPDATE snapshot_chunks
               SET status='done', rows_done=?, finished_at=?
               WHERE table_id=? AND chunk_id=?""",
            (rows, time.time(), table_id, chunk_id),
        )
        conn.commit()
        conn.close()

    def mark_failed(self, table_id: str, chunk_id: int, error: str):
        conn = self._connect()
        conn.execute(
            """UPDATE snapshot_chunks
               SET status='failed', error=?, finished_at=?
               WHERE table_id=? AND chunk_id=?""",
            (error[:2000], time.time(), table_id, chunk_id),
        )
        conn.commit()
        conn.close()

    def reset_running(self, table_ids: Optional[Iterable[str]] = None):
        conn = self._connect()
        where = "status='running'"
        params: List[str] = []
        if table_ids:
            table_where, table_params = _table_filter(table_ids)
            where = f"{where} AND {table_where}"
            params.extend(table_params)
        conn.execute(
            f"""UPDATE snapshot_chunks
                SET status='failed',
                    error='Reset from running during resume',
                    finished_at=?
                WHERE {where}""",
            [time.time(), *params],
        )
        conn.commit()
        conn.close()

    def counts(self, table_ids: Optional[Iterable[str]] = None) -> Tuple[int, int]:
        stats = self.stats(table_ids)
        return stats.done, stats.total

    def total_rows(self, table_ids: Optional[Iterable[str]] = None) -> int:
        return self.stats(table_ids).rows

    def stats(self, table_ids: Optional[Iterable[str]] = None) -> ProgressStats:
        conn = self._connect()
        where = "1=1"
        params: List[str] = []
        if table_ids:
            where, params = _table_filter(table_ids)
        row = conn.execute(
            f"""SELECT
                    COALESCE(SUM(CASE WHEN status='done' THEN 1 ELSE 0 END),0) done,
                    COALESCE(SUM(CASE WHEN status='pending' THEN 1 ELSE 0 END),0) pending,
                    COALESCE(SUM(CASE WHEN status='running' THEN 1 ELSE 0 END),0) running,
                    COALESCE(SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END),0) failed,
                    COUNT(*) total,
                    COALESCE(SUM(rows_done),0) rows
                FROM snapshot_chunks
                WHERE {where}""",
            params,
        ).fetchone()
        conn.close()
        return ProgressStats(
            done=int(row["done"]),
            pending=int(row["pending"]),
            running=int(row["running"]),
            failed=int(row["failed"]),
            total=int(row["total"]),
            rows=int(row["rows"]),
        )

    def print_summary(self, table_ids: Optional[Iterable[str]] = None):
        conn = self._connect()
        where = "1=1"
        params: List[str] = []
        if table_ids:
            where, params = _table_filter(table_ids)
        rows = conn.execute(
            f"""SELECT table_id,
                      COALESCE(partition_name, '(whole table)') partition_name,
                      SUM(CASE WHEN status='done'    THEN 1 ELSE 0 END) done,
                      SUM(CASE WHEN status='pending' THEN 1 ELSE 0 END) pending,
                      SUM(CASE WHEN status='failed'  THEN 1 ELSE 0 END) failed,
                      SUM(CASE WHEN status='running' THEN 1 ELSE 0 END) running,
                      COUNT(*) total,
                      COALESCE(SUM(rows_done),0) rows
               FROM snapshot_chunks
               WHERE {where}
               GROUP BY table_id, partition_name
               ORDER BY table_id, partition_name""",
            params,
        ).fetchall()
        conn.close()
        print("-" * 108)
        print(
            f"  {'Table':<28} {'Partition':<18} {'Done':>6} {'Pend':>6} "
            f"{'Fail':>6} {'Run':>5} {'Total':>6} {'Rows':>12}"
        )
        print("-" * 108)
        for r in rows:
            print(
                f"  {r['table_id']:<28} {r['partition_name']:<18} "
                f"{r['done']:>6} {r['pending']:>6} {r['failed']:>6} "
                f"{r['running']:>5} {r['total']:>6} {r['rows']:>12,}"
            )
        print("-" * 108)


def _table_filter(table_ids: Iterable[str]) -> Tuple[str, List[str]]:
    ids = list(table_ids)
    placeholders = ", ".join("?" for _ in ids)
    return f"table_id IN ({placeholders})", ids
