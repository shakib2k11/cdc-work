"""
ChunkPlanner builds table-aware work items for one or more snapshot jobs.

For partitioned tables, chunks are planned inside each configured Oracle
partition. For non-partitioned tables, chunks are planned across the whole
table. In both cases the range column defaults to the first PK column and can
be overridden with ``chunk_column`` in config.yaml.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import List, Optional

try:
    import oracledb as cx_Oracle
except ModuleNotFoundError:
    cx_Oracle = None

from config import Config, TableConfig
from oracle_sql import table_from_clause

log = logging.getLogger("planner")


@dataclass
class Chunk:
    table_id: str
    chunk_id: int
    partition_name: Optional[str]
    partition_value: Optional[str]
    pk_start: int
    pk_end: int
    est_rows: int = 0


class ChunkPlanner:
    def __init__(self, cfg: Config):
        self.cfg = cfg

    def plan(self, tables: List[TableConfig]) -> List[Chunk]:
        """Plan chunks for every selected table."""
        conn = self._connect()
        cur = conn.cursor()

        all_chunks: List[Chunk] = []
        try:
            for table in sorted(tables, key=lambda t: t.table_id):
                all_chunks.extend(self._plan_table(cur, table))
        finally:
            cur.close()
            conn.close()

        log.info(f"Total: {len(all_chunks):,} chunks across {len(tables)} table(s)")
        return all_chunks

    def _plan_table(self, cur: cx_Oracle.Cursor, table: TableConfig) -> List[Chunk]:
        chunks: List[Chunk] = []
        chunk_id = 0

        scopes = list(table.partitions.items()) if table.partitions else [(None, None)]
        for part_name, part_value in scopes:
            label = part_name or "whole table"
            log.info(f"  Planning {table.table_id} / {label} ...")

            from_clause = table_from_clause(table.fqn, part_name)

            where_clause = f"WHERE ({table.where})" if table.where else ""
            cur.execute(
                f"""
                SELECT MIN({table.chunk_column}), MAX({table.chunk_column}), COUNT(*)
                FROM   {from_clause}
                {where_clause}
                """
            )
            row = cur.fetchone()
            if row[0] is None:
                log.info(f"    {table.table_id} / {label}: empty, skipping")
                continue

            min_id, max_id, count = int(row[0]), int(row[1]), int(row[2])
            log.info(
                f"    {table.table_id} / {label}: {count:,} rows, "
                f"{table.chunk_column} {min_id}-{max_id}"
            )

            pk = min_id
            span = max(max_id - min_id + 1, 1)
            while pk <= max_id:
                end = min(pk + table.chunk_size - 1, max_id)
                est = min(table.chunk_size, int(count * (end - pk + 1) / span))
                chunks.append(
                    Chunk(
                        table_id=table.table_id,
                        chunk_id=chunk_id,
                        partition_name=part_name,
                        partition_value=part_value,
                        pk_start=pk,
                        pk_end=end,
                        est_rows=est,
                    )
                )
                chunk_id += 1
                pk = end + 1

        log.info(f"  {table.table_id}: {len(chunks):,} chunk(s)")
        return chunks

    def _connect(self) -> cx_Oracle.Connection:
        if cx_Oracle is None:
            raise RuntimeError("The oracledb package is required to plan Oracle chunks")

        cfg = self.cfg
        conn = cx_Oracle.connect(
            user=cfg.oracle_user,
            password=cfg.oracle_password,
            dsn=cfg.dsn,
        )
        conn.cursor().execute(
            "ALTER SESSION SET NLS_DATE_FORMAT='YYYY-MM-DD HH24:MI:SS'"
        )
        return conn
