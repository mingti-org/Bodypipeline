"""Shared SQL predicates for normalized-domain record queries."""

from __future__ import annotations

from collections.abc import Mapping

from sqlalchemy import Float, Integer, Numeric, case, cast, func

_NUMERIC_COLUMN_TYPES = (Integer, Float, Numeric)


def numeric_field_value(table, field: str, column_name: str | None = None):
    """Return a numeric SQL value or NULL for missing/non-numeric payloads."""

    extra = table.c.extra_payload[field]
    extra_number = case(
        (
            func.jsonb_typeof(extra) == "number",
            cast(extra.astext, Float),
        ),
        else_=None,
    )
    column = (
        table.c[column_name]
        if column_name and column_name in table.c
        else None
    )
    if column is None or not isinstance(column.type, _NUMERIC_COLUMN_TYPES):
        return extra_number
    return func.coalesce(cast(column, Float), extra_number)


def apply_numeric_filters(
    statement,
    *,
    table,
    column_map: Mapping[str, str] | None = None,
    number_gte: Mapping[str, float] | None = None,
    number_lt: Mapping[str, float] | None = None,
    non_numeric: set[str] | None = None,
):
    """Apply the same numeric semantics as FileStore directly in PostgreSQL."""

    for field, bound in (number_gte or {}).items():
        value = numeric_field_value(table, field, (column_map or {}).get(field))
        statement = statement.where(value.is_not(None), value >= bound)
    for field, bound in (number_lt or {}).items():
        value = numeric_field_value(table, field, (column_map or {}).get(field))
        statement = statement.where(value.is_not(None), value < bound)
    for field in non_numeric or ():
        value = numeric_field_value(table, field, (column_map or {}).get(field))
        statement = statement.where(value.is_(None))
    return statement


__all__ = ["apply_numeric_filters", "numeric_field_value"]
