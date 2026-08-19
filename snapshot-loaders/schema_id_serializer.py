"""Avro serializer that pins Confluent wire-format messages to a schema ID."""

from __future__ import annotations

from io import BytesIO
from struct import pack

from fastavro import parse_schema, schemaless_writer


class SchemaIdAvroSerializer:
    def __init__(self, schema_str: str, schema_id: int):
        self._schema = parse_schema(schema_str)
        self._schema_id = int(schema_id)

    def __call__(self, obj, ctx=None):
        if obj is None:
            return None

        with BytesIO() as out:
            out.write(pack(">bI", 0, self._schema_id))
            schemaless_writer(out, self._schema, obj)
            return out.getvalue()
