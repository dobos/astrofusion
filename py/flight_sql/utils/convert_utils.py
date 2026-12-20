import pyarrow as pa
from collections.abc import Callable, Iterable, Mapping
from typing import Any, TypeVar

T = TypeVar("T")

def dataclasses_to_table(items: Iterable[T], schema: pa.Schema, column_mapping: Mapping[str, str | Callable[[T], Any]] | None = None) -> pa.Table:
    column_mapping = column_mapping or {}
    rows = []

    for item in items:
        row = {}

        for field in schema:
            accessor = column_mapping.get(field.name, field.name)

            row[field.name] = (
                accessor(item)
                if callable(accessor)
                else getattr(item, accessor)
            )

        rows.append(row)

    return pa.Table.from_pylist(rows, schema=schema)