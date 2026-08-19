"""
Dynamic Debezium-style Avro envelope support.

Schema resolution order per table:
  1. Configured Schema Registry IDs.
  2. Existing Schema Registry subjects, usually ``<topic>-key/value``.
  3. Exact inline/file schemas configured in config.yaml.
  4. Generated fallback schemas from Oracle ALL_TAB_COLUMNS metadata.

Using the existing Schema Registry schemas is the safest path because it keeps
the backfill records byte-compatible with the Debezium connector's subjects.
"""

from __future__ import annotations

import copy
import datetime as _dt
import decimal
import json
import logging
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

from config import Config, TableConfig

log = logging.getLogger("envelope")

_IDENT_RE = re.compile(r"^[A-Z][A-Z0-9_$#]*$")
_EPOCH = _dt.datetime(1970, 1, 1)
_EPOCH_DATE = _dt.date(1970, 1, 1)


_SOURCE_SCHEMA = {
    "type": "record",
    "name": "Source",
    "namespace": "io.debezium.connector.oracle",
    "fields": [
        {"name": "version", "type": "string"},
        {"name": "connector", "type": "string"},
        {"name": "name", "type": "string"},
        {"name": "ts_ms", "type": "long"},
        {
            "name": "snapshot",
            "type": [
                {
                    "type": "string",
                    "connect.version": 1,
                    "connect.parameters": {
                        "allowed": "true,first,first_in_data_collection,last_in_data_collection,last,false,incremental"
                    },
                    "connect.default": "false",
                    "connect.name": "io.debezium.data.Enum",
                },
                "null",
            ],
            "default": "false",
        },
        {"name": "db", "type": "string"},
        {"name": "sequence", "type": ["null", "string"], "default": None},
        {"name": "ts_us", "type": ["null", "long"], "default": None},
        {"name": "ts_ns", "type": ["null", "long"], "default": None},
        {"name": "schema", "type": "string"},
        {"name": "table", "type": "string"},
        {"name": "txId", "type": ["null", "string"], "default": None},
        {"name": "scn", "type": ["null", "string"], "default": None},
        {"name": "commit_scn", "type": ["null", "string"], "default": None},
        {"name": "lcr_position", "type": ["null", "string"], "default": None},
        {"name": "rs_id", "type": ["null", "string"], "default": None},
        {"name": "ssn", "type": ["null", "long"], "default": None},
        {"name": "redo_thread", "type": ["null", "int"], "default": None},
        {"name": "user_name", "type": ["null", "string"], "default": None},
        {"name": "redo_sql", "type": ["null", "string"], "default": None},
        {"name": "row_id", "type": ["null", "string"], "default": None},
        {"name": "commit_ts_ms", "type": ["null", "long"], "default": None},
        {"name": "start_scn", "type": ["null", "string"], "default": None},
        {"name": "start_ts_ms", "type": ["null", "long"], "default": None},
        {"name": "txSeq", "type": ["null", "long"], "default": None},
    ],
    "connect.version": 1,
    "connect.name": "io.debezium.connector.oracle.Source",
}

_TRANSACTION_SCHEMA = {
    "type": "record",
    "name": "block",
    "namespace": "event",
    "fields": [
        {"name": "id", "type": "string"},
        {"name": "total_order", "type": "long"},
        {"name": "data_collection_order", "type": "long"},
    ],
    "connect.version": 1,
    "connect.name": "event.block",
}


@dataclass(frozen=True)
class OracleColumn:
    name: str
    data_type: str
    precision: Optional[int]
    scale: Optional[int]
    nullable: bool
    default: Optional[str]


@dataclass
class TableEnvelope:
    table: TableConfig
    cfg: Config
    columns: List[str]
    key_fields: List[Dict[str, Any]]
    value_fields: List[Dict[str, Any]]
    source_fields: List[Dict[str, Any]]
    envelope_fields: List[Dict[str, Any]]
    key_schema_str: str
    value_schema_str: str
    key_schema_id: Optional[int] = None
    value_schema_id: Optional[int] = None

    def row_to_key(self, row: Dict[str, Any]) -> Dict[str, Any]:
        return _project_key_record(row, self.key_fields)

    def row_to_envelope(self, row: Dict[str, Any], ts_ms: int) -> Dict[str, Any]:
        after = _project_record(row, self.value_fields)
        now_us = ts_ms * 1000
        now_ns = ts_ms * 1_000_000

        source_values = {
            "version": self.cfg.debezium_version,
            "connector": "oracle",
            "name": self.table.topic_prefix,
            "ts_ms": ts_ms,
            "snapshot": "true",
            "db": self.cfg.database_name,
            "sequence": None,
            "ts_us": now_us,
            "ts_ns": now_ns,
            "schema": self.table.schema,
            "table": self.table.table,
            "txId": None,
            "scn": None,
            "commit_scn": None,
            "lcr_position": None,
            "rs_id": None,
            "ssn": None,
            "redo_thread": None,
            "user_name": None,
            "redo_sql": None,
            "row_id": None,
            "commit_ts_ms": None,
            "start_scn": None,
            "start_ts_ms": ts_ms,
            "txSeq": None,
        }
        source = _project_record(source_values, self.source_fields)

        return _project_record(
            {
                "before": None,
                "after": after,
                "source": source,
                "transaction": None,
                "op": "r",
                "ts_ms": ts_ms,
                "ts_us": now_us,
                "ts_ns": now_ns,
            },
            self.envelope_fields,
        )


def load_table_envelope(cfg: Config, table: TableConfig, ora, schema_registry_client) -> TableEnvelope:
    configured_key_schema_str = _configured_schema(table.key_schema, table.key_schema_file)
    configured_value_schema_str = _configured_schema(table.value_schema, table.value_schema_file)
    key_schema_str = (
        _schema_from_id(schema_registry_client, table.key_schema_id)
        if table.key_schema_id is not None else None
    )
    value_schema_str = (
        _schema_from_id(schema_registry_client, table.value_schema_id)
        if table.value_schema_id is not None else None
    )

    if table.fetch_schema_from_registry and table.key_schema_id is None:
        key_schema_str = _schema_from_registry(
            schema_registry_client, table.key_subject_name
        )
    if table.fetch_schema_from_registry and table.value_schema_id is None:
        value_schema_str = _schema_from_registry(
            schema_registry_client, table.value_subject_name
        )

    key_schema_str = key_schema_str or configured_key_schema_str
    value_schema_str = value_schema_str or configured_value_schema_str

    metadata: Dict[str, OracleColumn] = {}
    if not value_schema_str or not key_schema_str or table.columns:
        metadata = _read_oracle_columns(ora, table)

    if value_schema_str:
        raw_value_schema = _parse_schema(value_schema_str)
        if table.value_schema_id is not None:
            value_schema = _ensure_id_value_schema(raw_value_schema, table)
        else:
            value_schema = _ensure_envelope_schema(raw_value_schema, cfg, table)
        value_schema_str = json.dumps(value_schema)
    else:
        columns = table.columns or list(metadata.keys())
        value_schema = _generate_value_schema(cfg, table, metadata, columns)
        value_schema_str = json.dumps(value_schema)
        log.info("%s: generated fallback value schema from Oracle metadata", table.table_id)

    value_fields = _extract_value_fields(value_schema)
    if not value_fields:
        raise ValueError(f"Could not find Debezium Value fields for {table.table_id}")

    if key_schema_str:
        key_schema = _parse_schema(key_schema_str)
    else:
        key_schema = _generate_key_schema(table, value_fields, metadata)
        key_schema_str = json.dumps(key_schema)
        log.info("%s: generated fallback key schema from table pk", table.table_id)

    key_fields = key_schema.get("fields", [])
    if not key_fields:
        raise ValueError(f"Could not find key fields for {table.table_id}")

    columns = table.columns or [field["name"] for field in value_fields]
    columns = [_oracle_identifier(name, f"{table.table_id}.column") for name in columns]

    source_fields = _extract_source_fields(value_schema)
    envelope_fields = value_schema.get("fields", [])
    log.info(
        "%s: envelope ready columns=%d key=%s topic=%s",
        table.table_id,
        len(columns),
        ",".join(field["name"] for field in key_fields),
        table.kafka_topic,
    )

    return TableEnvelope(
        table=table,
        cfg=cfg,
        columns=columns,
        key_fields=key_fields,
        value_fields=value_fields,
        source_fields=source_fields,
        envelope_fields=envelope_fields,
        key_schema_str=key_schema_str,
        value_schema_str=value_schema_str,
        key_schema_id=table.key_schema_id,
        value_schema_id=table.value_schema_id,
    )


def _schema_from_file(path: Optional[str]) -> Optional[str]:
    if not path:
        return None
    return Path(path).read_text(encoding="utf-8")


def _schema_from_inline(schema) -> Optional[str]:
    if schema is None:
        return None
    if isinstance(schema, str):
        return schema.strip()
    return json.dumps(schema)


def _configured_schema(inline_schema, schema_file: Optional[str]) -> Optional[str]:
    return _schema_from_inline(inline_schema) or _schema_from_file(schema_file)


def _schema_from_registry(schema_registry_client, subject: str) -> Optional[str]:
    try:
        registered = schema_registry_client.get_latest_version(subject)
        schema = getattr(registered, "schema", None)
        schema_str = (
            getattr(schema, "schema_str", None)
            or getattr(registered, "schema_str", None)
            or (schema if isinstance(schema, str) else None)
        )
        if schema_str:
            log.info("Loaded schema from Schema Registry subject %s", subject)
            return schema_str
    except Exception as exc:
        log.warning("Schema Registry subject %s unavailable: %s", subject, exc)
    return None


def _schema_from_id(schema_registry_client, schema_id: int) -> str:
    schema = schema_registry_client.get_schema(int(schema_id))
    schema_type = getattr(schema, "schema_type", None)
    if schema_type and str(schema_type).upper() != "AVRO":
        raise ValueError(f"Schema Registry id {schema_id} is {schema_type}, expected AVRO")
    schema_str = getattr(schema, "schema_str", None) or (schema if isinstance(schema, str) else None)
    if not schema_str:
        raise ValueError(f"Schema Registry id {schema_id} did not return an Avro schema string")
    log.info("Loaded schema from Schema Registry id %s", schema_id)
    return schema_str


def _parse_schema(schema_str: str) -> Dict[str, Any]:
    return json.loads(schema_str)


def _ensure_envelope_schema(schema: Dict[str, Any], cfg: Config, table: TableConfig) -> Dict[str, Any]:
    if schema.get("name") == "Envelope" and _field(schema, "source"):
        return schema

    if schema.get("type") == "record" and schema.get("fields"):
        value_schema = copy.deepcopy(schema)
        value_schema["name"] = "Value"
        value_schema.setdefault("connect.name", f"{table.kafka_topic}.Value")
        return _wrap_value_schema(cfg, table, value_schema)

    raise ValueError(f"Unsupported value schema for {table.table_id}")


def _ensure_id_value_schema(schema: Dict[str, Any], table: TableConfig) -> Dict[str, Any]:
    if schema.get("name") == "Envelope" and _field(schema, "source"):
        return schema
    raise ValueError(
        f"{table.table_id}: value_schema_id must reference the full Debezium "
        "Envelope schema, not only the inner table Value schema"
    )


def _wrap_value_schema(cfg: Config, table: TableConfig, value_schema: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "type": "record",
        "name": "Envelope",
        "namespace": _avro_namespace(table.kafka_topic),
        "fields": [
            {"name": "before", "type": ["null", value_schema], "default": None},
            {"name": "after", "type": ["null", "Value"], "default": None},
            {"name": "source", "type": copy.deepcopy(_SOURCE_SCHEMA)},
            {"name": "transaction", "type": ["null", copy.deepcopy(_TRANSACTION_SCHEMA)], "default": None},
            {"name": "op", "type": "string"},
            {"name": "ts_ms", "type": ["null", "long"], "default": None},
            {"name": "ts_us", "type": ["null", "long"], "default": None},
            {"name": "ts_ns", "type": ["null", "long"], "default": None},
        ],
        "connect.version": 2,
        "connect.name": f"{table.kafka_topic}.Envelope",
    }


def _generate_value_schema(
    cfg: Config,
    table: TableConfig,
    metadata: Dict[str, OracleColumn],
    columns: Iterable[str],
) -> Dict[str, Any]:
    fields = []
    for name in columns:
        col = metadata.get(name)
        if not col:
            raise ValueError(f"{table.table_id}: column {name} was not found in Oracle metadata")
        fields.append(_column_to_field(col))

    value_schema = {
        "type": "record",
        "name": "Value",
        "fields": fields,
        "connect.name": f"{table.kafka_topic}.Value",
    }
    return _wrap_value_schema(cfg, table, value_schema)


def _generate_key_schema(
    table: TableConfig,
    value_fields: List[Dict[str, Any]],
    metadata: Dict[str, OracleColumn],
) -> Dict[str, Any]:
    value_field_map = {field["name"]: field for field in value_fields}
    key_fields = []
    for pk in table.pk:
        if pk in value_field_map:
            key_type = _required(copy.deepcopy(value_field_map[pk]["type"]))
        elif pk in metadata:
            key_type = _required(_column_to_field(metadata[pk])["type"])
        else:
            key_type = "string"
        key_fields.append({"name": pk, "type": key_type})

    return {
        "type": "record",
        "name": "Key",
        "namespace": _avro_namespace(table.kafka_topic),
        "fields": key_fields,
        "connect.name": f"{table.kafka_topic}.Key",
    }


def _read_oracle_columns(ora, table: TableConfig) -> Dict[str, OracleColumn]:
    cur = ora.cursor()
    try:
        cur.execute(
            """
            SELECT COLUMN_NAME, DATA_TYPE, DATA_PRECISION, DATA_SCALE,
                   NULLABLE, DATA_DEFAULT
            FROM   ALL_TAB_COLUMNS
            WHERE  OWNER = :owner
            AND    TABLE_NAME = :table_name
            ORDER BY COLUMN_ID
            """,
            owner=table.schema,
            table_name=table.table,
        )
        rows = cur.fetchall()
    finally:
        cur.close()

    if not rows:
        raise ValueError(f"No Oracle metadata found for {table.table_id}")

    return {
        _oracle_identifier(row[0], f"{table.table_id}.column"): OracleColumn(
            name=_oracle_identifier(row[0], f"{table.table_id}.column"),
            data_type=str(row[1]).upper(),
            precision=int(row[2]) if row[2] is not None else None,
            scale=int(row[3]) if row[3] is not None else None,
            nullable=str(row[4]).upper() == "Y",
            default=str(row[5]).strip() if row[5] is not None else None,
        )
        for row in rows
    }


def _column_to_field(col: OracleColumn) -> Dict[str, Any]:
    avro_type = _oracle_type_to_avro(col)
    field: Dict[str, Any] = {"name": col.name}
    default = _oracle_default(col.default, avro_type)

    if col.nullable:
        if default is not None:
            field["type"] = [_with_connect_default(avro_type, default), "null"]
            field["default"] = default
        else:
            field["type"] = ["null", avro_type]
            field["default"] = None
    else:
        field["type"] = _with_connect_default(avro_type, default) if default is not None else avro_type
        if default is not None:
            field["default"] = default
    return field


def _oracle_type_to_avro(col: OracleColumn):
    data_type = col.data_type
    scale = col.scale or 0
    precision = col.precision

    if data_type in {"CHAR", "NCHAR", "VARCHAR2", "NVARCHAR2", "CLOB", "NCLOB", "LONG"}:
        return "string"
    if data_type in {"DATE", "TIMESTAMP", "TIMESTAMP(6)"} or data_type.startswith("TIMESTAMP"):
        return {
            "type": "long",
            "connect.version": 1,
            "connect.name": "io.debezium.time.Timestamp",
        }
    if data_type in {"BINARY_FLOAT", "FLOAT"}:
        return "float"
    if data_type == "BINARY_DOUBLE":
        return "double"
    if data_type in {"RAW", "LONG RAW", "BLOB"}:
        return "bytes"
    if data_type in {"DECIMAL", "NUMBER", "NUMERIC"}:
        if scale > 0:
            return _decimal_type(precision, scale)
        if precision is not None and precision <= 9:
            if precision <= 4:
                return {"type": "int", "connect.type": "int16"}
            return "int"
        return "long"
    return "string"


def _decimal_type(precision: Optional[int], scale: int) -> Dict[str, Any]:
    decimal_precision = int(precision or 38)
    decimal_scale = int(scale)
    if decimal_scale > decimal_precision:
        decimal_precision = decimal_scale
    return {
        "type": "bytes",
        "logicalType": "decimal",
        "precision": decimal_precision,
        "scale": decimal_scale,
        "connect.version": 1,
        "connect.parameters": {
            "scale": str(decimal_scale),
            "connect.decimal.precision": str(decimal_precision),
        },
        "connect.name": "org.apache.kafka.connect.data.Decimal",
    }


def _with_connect_default(avro_type, default):
    schema = copy.deepcopy(avro_type)
    if isinstance(schema, dict):
        schema["connect.default"] = str(default)
        return schema
    return {"type": schema, "connect.default": str(default)}


def _oracle_default(value: Optional[str], avro_type):
    if value is None:
        return None
    raw = value.strip()
    if not raw or raw.upper() in {"NULL", "SYSDATE", "SYSTIMESTAMP"}:
        return None
    if raw.startswith("'") and raw.endswith("'"):
        return raw[1:-1]

    schema = _non_null_type(avro_type)
    type_name = _type_name(schema)
    if type_name == "bytes":
        return None
    try:
        if type_name in {"int", "long"}:
            return int(raw)
        if type_name in {"float", "double"}:
            return float(raw)
    except ValueError:
        return None
    return raw


def _extract_value_fields(schema: Dict[str, Any]) -> List[Dict[str, Any]]:
    before = _field(schema, "before")
    if before:
        for member in _members(before["type"]):
            if isinstance(member, dict) and member.get("type") == "record":
                return member.get("fields", [])

    if schema.get("name") == "Value":
        return schema.get("fields", [])
    return []


def _extract_source_fields(schema: Dict[str, Any]) -> List[Dict[str, Any]]:
    source = _field(schema, "source")
    if not source:
        return copy.deepcopy(_SOURCE_SCHEMA["fields"])
    source_schema = _non_null_type(source["type"])
    if isinstance(source_schema, dict):
        return source_schema.get("fields", [])
    return copy.deepcopy(_SOURCE_SCHEMA["fields"])


def _field(schema: Dict[str, Any], name: str) -> Optional[Dict[str, Any]]:
    for field in schema.get("fields", []):
        if field.get("name") == name:
            return field
    return None


def _members(avro_type) -> List[Any]:
    return avro_type if isinstance(avro_type, list) else [avro_type]


def _non_null_type(avro_type):
    if isinstance(avro_type, list):
        for member in avro_type:
            if member != "null":
                return member
        return "null"
    return avro_type


def _allows_null(avro_type) -> bool:
    return isinstance(avro_type, list) and "null" in avro_type


def _required(avro_type):
    return _non_null_type(avro_type)


def _type_name(avro_type) -> str:
    if isinstance(avro_type, dict):
        return str(avro_type.get("type"))
    return str(avro_type)


def _project_record(values: Dict[str, Any], fields: List[Dict[str, Any]]) -> Dict[str, Any]:
    projected = {}
    for field in fields:
        name = field["name"]
        projected[name] = _coerce_field(values.get(name), field)
    return projected


def _project_key_record(values: Dict[str, Any], fields: List[Dict[str, Any]]) -> Dict[str, Any]:
    projected = {}
    for field in fields:
        name = field["name"]
        if values.get(name) is None:
            raise ValueError(f"Primary key field {name} is null")
        projected[name] = _coerce_value(values[name], _non_null_type(field["type"]))
    return projected


def _coerce_field(value: Any, field: Dict[str, Any]) -> Any:
    avro_type = field["type"]
    if value is None:
        if _allows_null(avro_type):
            return None
        if "default" in field:
            return field["default"]
        return _primitive_default(_non_null_type(avro_type))

    schema = _non_null_type(avro_type)
    return _coerce_value(value, schema)


def _coerce_value(value: Any, schema) -> Any:
    type_name = _type_name(schema)
    connect_name = schema.get("connect.name") if isinstance(schema, dict) else None

    if connect_name == "io.debezium.time.Timestamp":
        return _to_ms(value)
    if connect_name == "io.debezium.time.MicroTimestamp":
        return _to_ms(value) * 1000
    if connect_name == "io.debezium.time.NanoTimestamp":
        return _to_ms(value) * 1_000_000
    if connect_name == "io.debezium.time.Date":
        return _to_days(value)
    if connect_name == "io.debezium.time.Time":
        return _to_time_ms(value)
    if connect_name == "io.debezium.time.MicroTime":
        return _to_time_ms(value) * 1000
    if connect_name == "org.apache.kafka.connect.data.Decimal":
        scale = int(schema.get("scale", schema.get("connect.parameters", {}).get("scale", 0)))
        if schema.get("logicalType") == "decimal":
            return _to_decimal(value, scale)
        return _decimal_to_bytes(value, scale)

    if type_name in {"int", "long"}:
        return int(value)
    if type_name in {"float", "double"}:
        return float(value)
    if type_name == "boolean":
        if isinstance(value, str):
            return value.strip().upper() in {"1", "Y", "YES", "T", "TRUE"}
        return bool(value)
    if type_name == "bytes":
        if isinstance(value, bytes):
            return value
        if isinstance(value, memoryview):
            return value.tobytes()
        return bytes(value)
    if type_name == "string":
        if isinstance(value, (_dt.datetime, _dt.date, _dt.time)):
            return value.isoformat()
        return str(value)
    if type_name == "record" and isinstance(value, dict):
        return _project_record(value, schema.get("fields", []))

    return value


def _primitive_default(schema):
    type_name = _type_name(schema)
    if type_name in {"int", "long"}:
        return 0
    if type_name in {"float", "double"}:
        return 0.0
    if type_name == "boolean":
        return False
    if type_name == "bytes":
        return b""
    if type_name == "string":
        return ""
    return None


def _to_ms(value) -> Optional[int]:
    if value is None:
        return None
    if isinstance(value, _dt.datetime):
        if value.tzinfo is not None:
            return int(value.timestamp() * 1000)
        return int((value - _EPOCH).total_seconds() * 1000)
    if isinstance(value, _dt.date):
        dt = _dt.datetime(value.year, value.month, value.day)
        return int((dt - _EPOCH).total_seconds() * 1000)
    return int(value)


def _to_days(value) -> Optional[int]:
    if value is None:
        return None
    if isinstance(value, _dt.datetime):
        value = value.date()
    if isinstance(value, _dt.date):
        return (value - _EPOCH_DATE).days
    return int(value)


def _to_time_ms(value) -> Optional[int]:
    if value is None:
        return None
    if isinstance(value, _dt.datetime):
        value = value.time()
    if isinstance(value, _dt.time):
        return ((value.hour * 60 + value.minute) * 60 + value.second) * 1000 + (
            value.microsecond // 1000
        )
    return int(value)


def _to_decimal(value, scale: int) -> decimal.Decimal:
    quant = decimal.Decimal(1).scaleb(-scale)
    return decimal.Decimal(str(value)).quantize(quant)


def _decimal_to_bytes(value, scale: int) -> bytes:
    scaled = decimal.Decimal(str(value)) * (decimal.Decimal(10) ** scale)
    unscaled = int(scaled.to_integral_value())
    if unscaled == 0:
        return b"\x00"
    length = max(1, (unscaled.bit_length() + 8) // 8)
    return unscaled.to_bytes(length, byteorder="big", signed=True)


def _oracle_identifier(value: str, label: str) -> str:
    ident = str(value).strip().upper()
    if not _IDENT_RE.match(ident):
        raise ValueError(f"Invalid Oracle identifier for {label}: {value!r}")
    return ident


def _avro_namespace(topic: str) -> str:
    return ".".join(_avro_name(part) for part in topic.split("."))


def _avro_name(value: str) -> str:
    name = re.sub(r"[^A-Za-z0-9_]", "_", value)
    if not name or not re.match(r"^[A-Za-z_]", name):
        name = f"_{name}"
    return name
