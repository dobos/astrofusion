"""Small unit test for the created python reader."""

from datafusion.context import SessionContext
from datafusion_py_reader import PythonTableProvider


class CatalogueReader(PythonTableProvider):
    def __init__(self, records):
        self.records = records

    def schema(self):
        return {"source_id": "int64", "label": "string"}

    def rows(self):
        return self.records


class ScanReader(CatalogueReader):
    def __init__(self, records):
        super().__init__(records)
        self.filters_seen = []

    def supports_filters_pushdown(self, filters):
        # Inexact allows DataFusion to recheck the predicate.
        return ["Inexact"] * len(filters)

    def scan(self, projection, filters, limit):
        self.filters_seen.extend(filters)
        return self.records


def query(ctx, sql):
    return [row for batch in ctx.sql(sql).collect() for row in batch.to_pylist()]


if __name__ == "__main__":
    ctx = SessionContext()
    records = [(1, "M31"), (2, "NGC 6822")]
    # The adapter has to retain this temporary Python subclass instance.
    ctx.register_table("catalogue", CatalogueReader(records=records))
    assert query(ctx, "SELECT label FROM catalogue WHERE source_id = 2") == [
        {"label": "NGC 6822"}
    ]
    assert query(ctx, "SELECT count(*) AS n FROM catalogue") == [{"n": 2}]

    reader = ScanReader(records)
    ctx.register_table("scanned", reader)
    assert query(ctx, "SELECT label FROM scanned WHERE source_id = 1") == [
        {"label": "M31"}
    ]
    assert reader.filters_seen, "Expected scan() to receive a pushed filter"

    ctx.register_table("empty_catalogue", CatalogueReader([]))
    assert query(ctx, "SELECT count(*) AS n FROM empty_catalogue") == [{"n": 0}]
    print("Reader registration, rows, scan, projection, filtering and counts passed.")
