#!/usr/bin/env python3
"""
Oracle table snapshot loader for Debezium CDC backfills.

Usage:
  python loader.py                                  # start fresh
  python loader.py --resume                         # resume from checkpoint
  python loader.py --workers 16                     # override worker count
  python loader.py --dry-run                        # plan only, no reads
  python loader.py --tables G_DOCUMENT,G_BILL       # load selected tables
  python loader.py --partitions DOC_YR29,DOC_YR30   # partition filter
"""

import argparse
import logging
import signal
import sys
import time
from dataclasses import replace
from typing import Dict, List, Optional, Set

from config import Config, TableConfig
from planner import ChunkPlanner
from progress import ProgressDB
from pool import WorkerPool

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-5s [%(name)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S %z",
    stream=sys.stdout,
)
log = logging.getLogger("loader")

# Legacy fallback partition list — used only for old single-table config files
# that do not contain either `tables:` or `partitions:`.
_PARTITIONS_FALLBACK = {
    "DOC_YR10": 10, "DOC_YR11": 11, "DOC_YR16": 16,
    "DOC_YR18": 18, "DOC_YR19": 19, "DOC_YR20": 20,
    "DOC_YR21": 21, "DOC_YR22": 22, "DOC_YR23": 23,
    "DOC_YR24": 24, "DOC_YR25": 25, "DOC_YR26": 26,
    "DOC_YR27": 27, "DOC_YR28": 28, "DOC_YR29": 29,
}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config",     default="config.yaml")
    parser.add_argument("--resume",     action="store_true")
    parser.add_argument("--dry-run",    action="store_true")
    parser.add_argument("--workers",    type=int)
    parser.add_argument("--tables",     help="Comma-separated table names, e.g. G_DOCUMENT,G_BILL")
    parser.add_argument("--partitions", help="Comma-separated partition names, e.g. DOC_YR22,DOC_YR23")
    args = parser.parse_args()

    cfg = Config.load(args.config)
    if args.workers:
        cfg.workers = args.workers

    try:
        target_tables = cfg.select_tables(args.tables)
    except ValueError as exc:
        log.error(str(exc))
        sys.exit(1)

    target_tables = _apply_legacy_partition_fallback(cfg, target_tables)
    if args.partitions:
        target_tables = _filter_partitions(target_tables, args.partitions)

    cfg.tables = target_tables
    table_ids = [table.table_id for table in target_tables]
    log.info("Target tables: %s", ", ".join(table_ids))

    db = ProgressDB(cfg.checkpoint_db)

    if args.resume:
        db.reset_running(table_ids)
        chunks = db.pending_chunks(table_ids)
        chunks = _filter_resume_chunks(chunks, target_tables)
        if not chunks:
            log.error("No pending chunks in checkpoint. Run without --resume to start fresh.")
            sys.exit(1)
        log.info(f"Resuming: {len(chunks):,} pending chunks")
    else:
        log.info("Planning chunks ...")
        planner = ChunkPlanner(cfg)
        chunks = planner.plan(target_tables)
        db.init(chunks, table_ids)
        log.info(f"Planned {len(chunks):,} chunks over {len(target_tables)} table(s)")

    if args.dry_run:
        log.info("Dry run — chunk plan saved. Exiting.")
        db.print_summary(table_ids)
        return

    log.info(f"Starting {cfg.workers} workers")
    t0 = time.time()

    pool = WorkerPool(cfg, db)

    def _on_signal(sig, frame):
        log.info("Shutting down gracefully ...")
        pool.stop()
        sys.exit(0)

    signal.signal(signal.SIGINT,  _on_signal)
    signal.signal(signal.SIGTERM, _on_signal)

    pool.run(chunks)

    elapsed = time.time() - t0
    stats = db.stats(table_ids)
    if stats.done != stats.total:
        log.error(
            f"Incomplete: {stats.done:,}/{stats.total:,} chunks done | "
            f"pending={stats.pending:,} running={stats.running:,} "
            f"failed={stats.failed:,} | rows={stats.rows:,}"
        )
        db.print_summary(table_ids)
        sys.exit(1)

    log.info(
        f"Complete: {stats.done:,}/{stats.total:,} chunks | "
        f"{stats.rows:,} rows | "
        f"{elapsed / 60:.1f} min | "
        f"{stats.rows / elapsed:,.0f} rows/s"
    )


def _apply_legacy_partition_fallback(
    cfg: Config,
    tables: List[TableConfig],
) -> List[TableConfig]:
    if not cfg.legacy_partition_fallback:
        return tables

    updated = []
    for table in tables:
        if table.table_id == "IBASCOA2.G_DOCUMENT" and not table.partitions:
            log.info(
                "Old single-table config without partitions: using G_DOCUMENT fallback "
                "(%d partitions)",
                len(_PARTITIONS_FALLBACK),
            )
            updated.append(
                replace(
                    table,
                    partitions={k: str(v) for k, v in _PARTITIONS_FALLBACK.items()},
                )
            )
        else:
            updated.append(table)
    return updated


def _filter_partitions(tables: List[TableConfig], raw_names: str) -> List[TableConfig]:
    names = [name.strip().upper() for name in raw_names.split(",") if name.strip()]
    selected = []
    for table in tables:
        if not table.partitions:
            log.warning("%s has no configured partitions; skipping partition filter", table.table_id)
            continue
        filtered = table.with_partitions(names)
        if filtered.partitions:
            selected.append(filtered)

    if not selected:
        available = []
        for table in tables:
            available.extend(f"{table.table_id}:{name}" for name in sorted(table.partitions))
        log.error(
            "No valid partitions matched %r. Available: %s",
            raw_names,
            ", ".join(available) or "(none)",
        )
        sys.exit(1)

    log.info("CLI --partitions override: %s", ", ".join(names))
    return selected


def _filter_resume_chunks(chunks, tables: List[TableConfig]):
    allowed: Dict[str, Optional[Set[str]]] = {
        table.table_id: set(table.partitions) if table.partitions else None
        for table in tables
    }
    return [
        chunk
        for chunk in chunks
        if allowed.get(chunk.table_id) is None
        or chunk.partition_name in allowed.get(chunk.table_id, set())
    ]


if __name__ == "__main__":
    main()
