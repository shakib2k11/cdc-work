"""
Worker pool — multiprocessing, one process per worker slot.

Each worker opens its own Oracle connection, reads table-aware chunks, serializes
rows into the target table's Debezium-compatible Avro envelope, and writes them
to the table's Kafka topic.
"""

from __future__ import annotations

import logging
import multiprocessing
import time
from dataclasses import dataclass
from typing import Dict, List, Optional

try:
    import oracledb as cx_Oracle
except ModuleNotFoundError:
    cx_Oracle = None

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField

from config import Config
from oracle_sql import table_from_clause
from planner import Chunk
from progress import ProgressDB, format_eta, format_pct
from envelope import TableEnvelope, load_table_envelope
from schema_id_serializer import SchemaIdAvroSerializer

log = logging.getLogger("pool")


# ─────────────────────────────────────────────────────────────────────────────
# Worker pool
# ─────────────────────────────────────────────────────────────────────────────

class WorkerPool:
    def __init__(self, cfg: Config, db: ProgressDB):
        self.cfg = cfg
        self.db  = db
        self._procs: List[multiprocessing.Process] = []
        self._queue = multiprocessing.Queue(maxsize=cfg.workers * 8)
        self._stop  = multiprocessing.Event()

    def run(self, chunks: List[Chunk]):
        # Start worker processes
        for wid in range(self.cfg.workers):
            p = multiprocessing.Process(
                target=_worker_process,
                args=(wid, self.cfg, self._queue, self._stop),
                daemon=True,
                name=f"worker-{wid}",
            )
            p.start()
            self._procs.append(p)

        log.info(f"Started {self.cfg.workers} worker processes")

        # Feed work
        for chunk in chunks:
            if self._stop.is_set():
                break
            self._queue.put(chunk)

        # Send one sentinel per worker
        for _ in self._procs:
            self._queue.put(None)

        # Monitor progress
        self._monitor()

    def _monitor(self):
        interval = 20
        prev_rows = 0
        prev_done = 0
        prev_t = time.time()
        table_ids = [table.table_id for table in self.cfg.tables]

        while any(p.is_alive() for p in self._procs):
            time.sleep(interval)
            if self._stop.is_set():
                break

            stats = self.db.stats(table_ids)
            now = time.time()
            elapsed = max(now - prev_t, 0.001)
            row_rate = (stats.rows - prev_rows) / elapsed
            chunk_rate = (stats.done - prev_done) / elapsed
            eta = format_eta(stats.remaining / chunk_rate if chunk_rate > 0 else None)

            log.info(
                f"Progress  chunks={stats.done:,}/{stats.total:,} "
                f"({format_pct(stats.done, stats.total)}%)  "
                f"remaining={stats.remaining:,}  "
                f"pending={stats.pending:,} running={stats.running:,} failed={stats.failed:,}  "
                f"rows={stats.rows:,}  row_rate={row_rate:,.0f}/s  "
                f"chunk_rate={chunk_rate * 60:.2f}/m  eta≈{eta}"
            )
            prev_rows = stats.rows
            prev_done = stats.done
            prev_t = now

        for p in self._procs:
            p.join(timeout=30)

    def stop(self):
        self._stop.set()
        for p in self._procs:
            p.terminate()


# ─────────────────────────────────────────────────────────────────────────────
# Worker process entry point (runs in subprocess)
# ─────────────────────────────────────────────────────────────────────────────

def _worker_process(
    wid: int,
    cfg: Config,
    queue: multiprocessing.Queue,
    stop: multiprocessing.Event,
):
    logging.basicConfig(
        level=logging.INFO,
        format=f"%(asctime)s %(levelname)-5s [w{wid:02d}] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S %z",
    )
    log = logging.getLogger(f"worker.{wid}")

    db = ProgressDB(cfg.checkpoint_db)

    try:
        ora = _ora_connect(cfg)
        producer, sr = _kafka_producer(cfg)
        runtime_cache = _TableRuntimeCache(cfg, ora, sr)
        log.info("Ready")
    except Exception as e:
        log.error(f"Startup failed: {e}")
        return

    rows_total = 0

    while not stop.is_set():
        chunk: Optional[Chunk] = None
        try:
            chunk = queue.get(timeout=5)
        except Exception:
            continue

        if chunk is None:
            break  # sentinel

        # Claim chunk (prevents duplicate processing on resume)
        if not db.claim(chunk.table_id, chunk.chunk_id, wid):
            log.debug(f"Chunk {chunk.table_id}/{chunk.chunk_id} already claimed, skipping")
            continue

        try:
            n = _process_chunk(cfg, chunk, ora, producer, runtime_cache, log)
            db.mark_done(chunk.table_id, chunk.chunk_id, n)
            rows_total += n
            log.debug(
                f"Chunk {chunk.table_id}/{chunk.chunk_id} ({chunk.partition_name} "
                f"{chunk.pk_start}-{chunk.pk_end}): {n:,} rows"
            )
        except Exception as e:
            log.error(f"Chunk {chunk.table_id}/{chunk.chunk_id} failed: {e}", exc_info=True)
            db.mark_failed(chunk.table_id, chunk.chunk_id, str(e))
            # Reconnect Oracle on error — handle stale/broken connections
            try:
                ora.close()
            except Exception:
                pass
            try:
                ora = _ora_connect(cfg)
                runtime_cache = _TableRuntimeCache(cfg, ora, sr)
            except Exception as re:
                log.error(f"Reconnect failed: {re}")
                break

    producer.flush(timeout=60)
    ora.close()
    log.info(f"Done. Total rows produced: {rows_total:,}")


# ─────────────────────────────────────────────────────────────────────────────
# Table runtime cache
# ─────────────────────────────────────────────────────────────────────────────


@dataclass
class _TableRuntime:
    envelope: TableEnvelope
    value_serializer: AvroSerializer
    key_serializer: AvroSerializer


class _TableRuntimeCache:
    def __init__(self, cfg: Config, ora: cx_Oracle.Connection, sr: SchemaRegistryClient):
        self.cfg = cfg
        self.ora = ora
        self.sr = sr
        self._cache: Dict[str, _TableRuntime] = {}

    def get(self, table_id: str) -> _TableRuntime:
        runtime = self._cache.get(table_id)
        if runtime:
            return runtime

        table = self.cfg.table_map[table_id]
        envelope = load_table_envelope(self.cfg, table, self.ora, self.sr)
        runtime = _TableRuntime(
            envelope=envelope,
            value_serializer=_build_serializer(
                self.sr,
                envelope.value_schema_str,
                envelope.value_schema_id,
                table.value_subject_name,
            ),
            key_serializer=_build_serializer(
                self.sr,
                envelope.key_schema_str,
                envelope.key_schema_id,
                table.key_subject_name,
            ),
        )
        self._cache[table_id] = runtime
        return runtime


# ─────────────────────────────────────────────────────────────────────────────
# Core chunk processor
# ─────────────────────────────────────────────────────────────────────────────

def _process_chunk(
    cfg: Config,
    chunk: Chunk,
    ora: cx_Oracle.Connection,
    producer: Producer,
    runtime_cache: _TableRuntimeCache,
    log: logging.Logger,
) -> int:
    """
    Read one chunk from Oracle and produce it to the table's Kafka topic.
    """
    runtime = runtime_cache.get(chunk.table_id)
    envelope_builder = runtime.envelope
    table = envelope_builder.table
    col_list = ", ".join(envelope_builder.columns)
    from_clause = table_from_clause(table.fqn, chunk.partition_name)

    predicates = [f"{table.chunk_column} BETWEEN :pk_start AND :pk_end"]
    if table.where:
        predicates.append(f"({table.where})")
    where_clause = " AND ".join(predicates)

    sql = f"""
        SELECT {col_list}
        FROM   {from_clause}
        WHERE  {where_clause}
    """

    cur = ora.cursor()
    cur.arraysize    = cfg.arraysize
    cur.prefetchrows = cfg.prefetchrows
    binds = {"pk_start": chunk.pk_start, "pk_end": chunk.pk_end}
    cur.execute(sql, binds)

    topic     = table.kafka_topic
    flush_n   = cfg.kafka_flush_every
    count     = 0
    ts_ms     = int(time.time() * 1000)

    while True:
        batch = cur.fetchmany(cfg.arraysize)
        if not batch:
            break

        for raw_row in batch:
            row = dict(zip(envelope_builder.columns, raw_row))
            envelope = envelope_builder.row_to_envelope(row, ts_ms)

            producer.produce(
                topic=topic,
                key=runtime.key_serializer(
                    envelope_builder.row_to_key(row),
                    SerializationContext(topic, MessageField.KEY),
                ),
                value=runtime.value_serializer(
                    envelope,
                    SerializationContext(topic, MessageField.VALUE),
                ),
                on_delivery=_on_delivery,
            )
            count += 1
            # Non-blocking poll to drain internal queue
            producer.poll(0)

        # Periodic flush to bound memory usage and confirm delivery
        if count % flush_n == 0:
            producer.flush(timeout=60)

    cur.close()
    return count


def _on_delivery(err, msg):
    if err:
        logging.getLogger("worker").error(f"Kafka delivery error: {err}")


def _constant_subject(subject: str):
    return lambda ctx, record_name: subject


def _build_serializer(
    sr: SchemaRegistryClient,
    schema_str: str,
    schema_id: Optional[int],
    subject: str,
):
    if schema_id is not None:
        return SchemaIdAvroSerializer(schema_str, schema_id)
    return AvroSerializer(
        sr,
        schema_str,
        conf={"subject.name.strategy": _constant_subject(subject)},
    )


# ─────────────────────────────────────────────────────────────────────────────
# Connection factories
# ─────────────────────────────────────────────────────────────────────────────

def _ora_connect(cfg: Config) -> cx_Oracle.Connection:
    if cx_Oracle is None:
        raise RuntimeError("The oracledb package is required to read Oracle chunks")

    conn = cx_Oracle.connect(
        user=cfg.oracle_user,
        password=cfg.oracle_password,
        dsn=cfg.dsn,
    )
    cur = conn.cursor()
    cur.execute("ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS'")
    cur.execute("ALTER SESSION SET NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF6'")
    cur.execute("ALTER SESSION SET OPTIMIZER_MODE = ALL_ROWS")
    cur.close()
    return conn


def _kafka_producer(cfg: Config):
    sr = SchemaRegistryClient({"url": cfg.schema_registry_url})

    p = Producer({
        "bootstrap.servers":                       cfg.kafka_bootstrap,
        "batch.size":                              cfg.kafka_batch_size,
        "linger.ms":                               cfg.kafka_linger_ms,
        "compression.type":                        cfg.kafka_compression,
        "acks":                                    cfg.kafka_acks,
        "max.in.flight.requests.per.connection":   5,
        "queue.buffering.max.messages":            cfg.kafka_queue_max_messages,
        "queue.buffering.max.kbytes":              cfg.kafka_queue_max_kbytes,
        "retries":                                 10,
        "retry.backoff.ms":                        500,
        "enable.idempotence":                      False,
        "socket.send.buffer.bytes":                1_048_576,
    })
    return p, sr
