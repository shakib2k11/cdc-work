"""
Configuration loaded from config.yaml.

The loader now supports multiple table jobs in one run. Existing single-table
configs still load as a one-item ``tables`` list for backwards compatibility.
Secrets such as the Oracle password can be overridden via ORACLE_PASSWORD.
"""

from __future__ import annotations

import logging
import os
import re
from collections.abc import Iterable
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

_IDENT_RE = re.compile(r"^[A-Z][A-Z0-9_$#]*$")


def _identifier(value: str, label: str) -> str:
    ident = str(value).strip().upper()
    if not _IDENT_RE.match(ident):
        raise ValueError(
            f"Invalid Oracle identifier for {label}: {value!r}. "
            "Use unquoted Oracle identifiers only."
        )
    return ident


def _path_from_config(value: Optional[str], config_dir: Path) -> Optional[str]:
    if not value:
        return None
    path = Path(str(value))
    if not path.is_absolute():
        path = config_dir / path
    return str(path)


def _optional_int(value) -> Optional[int]:
    if value is None or value == "":
        return None
    return int(value)


def _list(value, label: str) -> List[str]:
    if value is None:
        return []
    if isinstance(value, str):
        items = [v.strip() for v in value.split(",") if v.strip()]
    elif isinstance(value, Iterable):
        items = [str(v).strip() for v in value if str(v).strip()]
    else:
        raise ValueError(f"{label} must be a string or list")
    return items


def _default_kafka_topic(schema: str, table: str) -> str:
    return f"c1.{schema}.{table}.BACKFILL"


@dataclass(frozen=True)
class TableConfig:
    schema: str
    table: str
    pk: List[str]
    kafka_topic: str
    chunk_size: int
    chunk_column: str
    columns: List[str] = field(default_factory=list)
    partitions: Dict[str, Optional[str]] = field(default_factory=dict)
    where: Optional[str] = None
    key_schema: Optional[Any] = None
    value_schema: Optional[Any] = None
    key_schema_file: Optional[str] = None
    value_schema_file: Optional[str] = None
    key_schema_id: Optional[int] = None
    value_schema_id: Optional[int] = None
    key_subject: Optional[str] = None
    value_subject: Optional[str] = None
    fetch_schema_from_registry: bool = True

    @property
    def table_id(self) -> str:
        return f"{self.schema}.{self.table}"

    @property
    def fqn(self) -> str:
        return self.table_id

    @property
    def key_subject_name(self) -> str:
        return self.key_subject or f"{self.kafka_topic}-key"

    @property
    def value_subject_name(self) -> str:
        return self.value_subject or f"{self.kafka_topic}-value"

    @property
    def topic_prefix(self) -> str:
        suffix = f".{self.schema}.{self.table}.BACKFILL"
        if self.kafka_topic.endswith(suffix):
            return self.kafka_topic[: -len(suffix)]

        suffix = f".{self.schema}.{self.table}"
        if self.kafka_topic.endswith(suffix):
            return self.kafka_topic[: -len(suffix)]
        return self.kafka_topic.split(".", 1)[0]

    def with_partitions(self, names: Iterable[str]) -> "TableConfig":
        wanted = {_identifier(name, "partition") for name in names}
        return replace(
            self,
            partitions={k: v for k, v in self.partitions.items() if k in wanted},
        )


@dataclass
class Config:
    # Oracle
    oracle_host: str
    oracle_port: int
    oracle_user: str
    oracle_password: str
    oracle_service_name: Optional[str] = None
    oracle_sid: Optional[str] = None

    # Oracle read tuning
    arraysize: int = 5_000
    prefetchrows: int = 5_001

    # Chunking and parallelism defaults
    chunk_size: int = 500_000
    workers: int = 16

    # Kafka
    kafka_bootstrap: str = "kafka-cdc-1:9092,kafka-cdc-2:9092,kafka-cdc-3:9092"
    schema_registry_url: str = "http://schema-registry-cdc:8081"

    # Kafka producer tuning
    kafka_batch_size: int = 1_048_576
    kafka_linger_ms: int = 20
    kafka_compression: str = "lz4"
    kafka_acks: str = "1"
    kafka_queue_max_messages: int = 1_000_000
    kafka_queue_max_kbytes: int = 2_097_152
    kafka_flush_every: int = 100_000

    # Debezium/source metadata
    database_name: str = "IBAS"
    debezium_version: str = "2.4.0.Final"

    # Checkpoint
    checkpoint_db: str = "/data/snapshot_checkpoint.db"

    # Table jobs
    tables: List[TableConfig] = field(default_factory=list)
    legacy_partition_fallback: bool = False

    @property
    def dsn(self) -> str:
        import oracledb

        if self.oracle_service_name:
            return oracledb.makedsn(
                self.oracle_host,
                self.oracle_port,
                service_name=self.oracle_service_name,
            )

        if self.oracle_sid:
            return oracledb.makedsn(
                self.oracle_host,
                self.oracle_port,
                sid=self.oracle_sid,
            )

        raise ValueError("Either oracle_service_name or oracle_sid must be set")

    @property
    def table_map(self) -> Dict[str, TableConfig]:
        return {table.table_id: table for table in self.tables}

    def select_tables(self, names: Optional[str]) -> List[TableConfig]:
        if not names:
            return list(self.tables)

        wanted = {name.strip().upper() for name in names.split(",") if name.strip()}
        selected = [
            table
            for table in self.tables
            if table.table in wanted or table.table_id in wanted
        ]
        if not selected:
            available = ", ".join(t.table_id for t in self.tables)
            raise ValueError(f"No tables matched {names!r}. Available: {available}")
        return selected

    @classmethod
    def load(cls, path: str) -> "Config":
        import yaml

        config_path = Path(path).resolve()
        with open(config_path, encoding="utf-8") as f:
            raw = yaml.safe_load(f) or {}

        password = os.environ.get("ORACLE_PASSWORD") or raw.get("oracle_password", "")
        database_name = raw.get("database_name") or raw.get("oracle_sid") or "IBAS"
        cfg = cls(
            oracle_host=raw["oracle_host"],
            oracle_port=int(raw.get("oracle_port", 1521)),
            oracle_user=raw.get("oracle_user", "IBASCOA2"),
            oracle_password=password,
            oracle_service_name=raw.get("oracle_service_name"),
            oracle_sid=raw.get("oracle_sid"),
            arraysize=int(raw.get("arraysize", 5_000)),
            prefetchrows=int(raw.get("prefetchrows", 5_001)),
            chunk_size=int(raw.get("chunk_size", 500_000)),
            workers=int(raw.get("workers", 16)),
            kafka_bootstrap=raw.get(
                "kafka_bootstrap",
                "kafka-cdc-1:9092,kafka-cdc-2:9092,kafka-cdc-3:9092",
            ),
            schema_registry_url=raw.get(
                "schema_registry_url",
                "http://schema-registry-cdc:8081",
            ),
            kafka_batch_size=int(raw.get("kafka_batch_size", 1_048_576)),
            kafka_linger_ms=int(raw.get("kafka_linger_ms", 20)),
            kafka_compression=raw.get("kafka_compression", "lz4"),
            kafka_acks=str(raw.get("kafka_acks", "1")),
            kafka_queue_max_messages=int(raw.get("kafka_queue_max_messages", 1_000_000)),
            kafka_queue_max_kbytes=int(raw.get("kafka_queue_max_kbytes", 2_097_152)),
            kafka_flush_every=int(raw.get("kafka_flush_every", 100_000)),
            database_name=database_name,
            debezium_version=raw.get("debezium_version", "2.4.0.Final"),
            checkpoint_db=raw.get("checkpoint_db", "/data/snapshot_checkpoint.db"),
            legacy_partition_fallback=("tables" not in raw and "partitions" not in raw),
        )
        cfg.tables = _load_tables(raw, cfg, config_path.parent)

        logger.info(
            "Config loaded: host=%r user=%r dsn=%r password_set=%s tables=%s",
            cfg.oracle_host,
            cfg.oracle_user,
            cfg.oracle_service_name or cfg.oracle_sid,
            bool(password),
            ", ".join(t.table_id for t in cfg.tables),
        )
        return cfg


def _load_tables(raw: dict, cfg: Config, config_dir: Path) -> List[TableConfig]:
    if "tables" in raw:
        table_items = raw.get("tables") or []
        if not isinstance(table_items, list):
            raise ValueError("tables must be a list")
        if not table_items:
            raise ValueError("tables must contain at least one table entry")
        return [_load_table(item, cfg, config_dir) for item in table_items]

    legacy_schema = _identifier(raw.get("schema", "IBASCOA2"), "schema")
    legacy_name = _identifier(raw.get("table", "G_DOCUMENT"), "table")
    legacy_table = {
        "schema": legacy_schema,
        "table": legacy_name,
        "pk": raw.get("pk", "DOCUMENT_ID"),
        "kafka_topic": raw.get("kafka_topic", _default_kafka_topic(legacy_schema, legacy_name)),
        "chunk_size": raw.get("chunk_size", cfg.chunk_size),
        "partitions": raw.get("partitions") or {},
    }
    return [_load_table(legacy_table, cfg, config_dir)]


def _load_table(raw: dict, cfg: Config, config_dir: Path) -> TableConfig:
    if not isinstance(raw, dict):
        raise ValueError("Each table entry must be an object")

    schema = _identifier(raw.get("schema", "IBASCOA2"), "schema")
    table = _identifier(raw["table"], "table")
    pk = [_identifier(col, f"{table}.pk") for col in _list(raw.get("pk"), "pk")]
    if not pk:
        raise ValueError(f"{schema}.{table} must define pk")

    chunk_column = _identifier(raw.get("chunk_column") or pk[0], f"{table}.chunk_column")
    columns = [_identifier(col, f"{table}.columns") for col in _list(raw.get("columns"), "columns")]

    topic = raw.get("kafka_topic") or _default_kafka_topic(schema, table)
    partitions = {
        _identifier(name, f"{table}.partition"): str(value) if value is not None else None
        for name, value in (raw.get("partitions") or {}).items()
    }

    return TableConfig(
        schema=schema,
        table=table,
        pk=pk,
        kafka_topic=topic,
        chunk_size=int(raw.get("chunk_size", cfg.chunk_size)),
        chunk_column=chunk_column,
        columns=columns,
        partitions=partitions,
        where=raw.get("where"),
        key_schema=raw.get("key_schema"),
        value_schema=raw.get("value_schema"),
        key_schema_file=_path_from_config(raw.get("key_schema_file"), config_dir),
        value_schema_file=_path_from_config(raw.get("value_schema_file"), config_dir),
        key_schema_id=_optional_int(raw.get("key_schema_id")),
        value_schema_id=_optional_int(raw.get("value_schema_id")),
        key_subject=raw.get("key_subject"),
        value_subject=raw.get("value_subject"),
        fetch_schema_from_registry=bool(raw.get("fetch_schema_from_registry", True)),
    )
