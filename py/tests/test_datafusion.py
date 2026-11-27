"""Small unit test for the created python reader."""

from datafusion.context import SessionContext
from datafusion_py_reader import PythonTableProvider

import unittest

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

class SimpleTest(unittest.TestCase):
    def register(self, records):
        ctx = SessionContext()
        reader = ScanReader(records)
        ctx.register_table("sources", reader)
        return ctx, reader

    def test_projection(self):
        records = [(1, "M31"), (2, "NGC 6822")]
        ctx, _ = self.register(records)

        self.assertEqual(query(ctx, "SELECT label FROM sources WHERE source_id = 2"), [{"label": "NGC 6822"}])
        self.assertEqual(query(ctx, "SELECT count(*) AS n FROM sources"), [{"n": 2}])

    def test_filters(self):
        records = [(1, "M31"), (2, "NGC 6822")]
        ctx, reader = self.register(records)

        self.assertEqual(query(ctx, "SELECT label FROM sources WHERE source_id = 1"), [{"label": "M31"}])
        self.assertTrue(reader.filters_seen)

    def test_empty_catalogue(self):
        ctx, _ = self.register([])

        self.assertEqual(query(ctx, "SELECT count(*) AS n FROM sources"), [{"n": 0}])

if __name__ == "__main__":
    unittest.main()
