"""Small helpers for Oracle SQL fragments used by snapshot queries."""

from __future__ import annotations

from typing import Optional


def table_from_clause(
    fqn: str,
    partition_name: Optional[str],
) -> str:
    clause = fqn
    if partition_name:
        clause = f"{clause} PARTITION ({partition_name})"
    return clause
