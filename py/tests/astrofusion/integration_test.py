"""Integration smoke tests. Run with python integration_test.py -v."""
import gc
import re
import unittest

import pyarrow as pa
from datafusion.context import SessionContext
from datafusion_py_reader import PythonTableProvider


FIELDS = {"source_id": "int64", "galaxy": "string", "flux": "float64", "usable": "bool"}
RECORDS = [
    (1, "M31", 1.5, True),
    (2, "M31", 4.0, False),
    (3, "NGC6822", 2.5, True),
    (4, "M31", None, True),
    (5, "NGC6822", 6.0, True),
]


def query(ctx, sql):
    return [row for batch in ctx.sql(sql).collect() for row in batch.to_pylist()]


class RowsReader(PythonTableProvider):
    def __init__(self, records, fields=None):
        self.records = records
        self.fields = FIELDS if fields is None else fields

    def schema(self):
        return self.fields

    def rows(self):
        return self.records


class IndexedReader(RowsReader):
    """Recognize only simple ID predicates. All other exact matches are declined."""
    # Accept both SQL-style literals and DataFusion's typed integer display.
    id_filter = re.compile(
        r'(?:[\w"]+\.)*"?source_id"?\s*(=|>=)\s*(?:Int(?:32|64)\((-?\d+)\)|(-?\d+))',
        re.IGNORECASE,
    )

    def __init__(self, records):
        super().__init__(records)
        self.by_id = {row[0]: row for row in records}
        self.scans = []
        self.lookups = []
        self.ranges = []
        self.offered = []
        self.metadata_calls = set()

    def table_type(self):
        self.metadata_calls.add("table_type")
        return "View"

    def get_table_definition(self):
        self.metadata_calls.add("definition")
        return "CREATE VIEW catalogue AS SELECT * FROM raw_catalogue"

    def statistics(self):
        self.metadata_calls.add("statistics")
        return {"num_rows": len(self.records)}

    def constraints(self):
        self.metadata_calls.add("constraints")
        return {"primary_key": ["source_id"]}

    def supports_filters_pushdown(self, filters):
        self.offered.extend(filters)
        modes = []
        for expr in filters:
            if self.id_filter.fullmatch(expr.strip()):
                modes.append("Exact")
            elif "flux" in expr.lower():
                modes.append("Inexact")
            else:
                modes.append("Unsupported")
        return modes

    def index_lookup(self, keys):
        self.lookups.append(tuple(keys))
        return [self.by_id[key] for key in keys if key in self.by_id]

    def index_range_scan(self, start, end, column):
        self.ranges.append((start, end, column))
        return [row for row in self.records
                if (start is None or row[0] >= start) and (end is None or row[0] <= end)]

    def scan(self, projection, filters, limit):
        self.scans.append((tuple(projection), tuple(filters), limit))
        rows = self.records
        for expr in filters:
            match = self.id_filter.fullmatch(expr.strip())
            if match:
                op, typed, plain = match.groups()
                key = int(typed or plain)
                candidates = (self.index_lookup([key]) if op == "="
                              else self.index_range_scan(key, None, "source_id"))
                ids = {row[0] for row in candidates}
                rows = [row for row in rows if row[0] in ids]
            # For an inexact flux filter return a superset for DataFusion to recheck.
        return rows if limit is None else rows[:limit]  # Rust applies projection.


class ListLike:
    def tolist(self):
        return [[7]]


class ProviderSmokeTest(unittest.TestCase):
    def setUp(self):
        self.ctx = SessionContext()

    def test_lifetime_rows_fallback_and_aggregation(self):
        self.ctx.register_table("catalogue", RowsReader(records=RECORDS))
        gc.collect()
        result = query(self.ctx, """
            SELECT galaxy, count(*) AS n, count(flux) AS measured, sum(flux) AS total
            FROM catalogue WHERE usable GROUP BY galaxy ORDER BY galaxy
        """)
        self.assertEqual(result, [
            {"galaxy": "M31", "n": 2, "measured": 1, "total": 1.5},
            {"galaxy": "NGC6822", "n": 2, "measured": 2, "total": 8.5},
        ])
        self.assertEqual(query(self.ctx, "SELECT count(*) AS n FROM catalogue"), [{"n": 5}])

    def test_metadata_and_projection(self):
        reader = IndexedReader(RECORDS)
        self.ctx.register_table("catalogue", reader)
        self.assertEqual(reader.metadata_calls, {"table_type", "definition", "statistics", "constraints"})
        self.assertEqual(query(self.ctx, "SELECT galaxy FROM catalogue ORDER BY galaxy"),
                         [{"galaxy": name} for name in sorted(row[1] for row in RECORDS)])
        self.assertIn((1,), [projection for projection, _, _ in reader.scans])

    def test_exact_key_hits_and_misses(self):
        reader = IndexedReader(RECORDS)
        self.ctx.register_table("catalogue", reader)
        for key, expected in [(2, [{"flux": 4.0}]), (99, [])]:
            with self.subTest(key=key):
                result = query(self.ctx, f"SELECT flux FROM catalogue WHERE source_id = {key}")
                self.assertEqual(result, expected)
                self.assertIn((key,), reader.lookups, msg=reader.offered)

    def test_mixed_filter_modes(self):
        reader = IndexedReader(RECORDS)
        self.ctx.register_table("catalogue", reader)
        result = query(self.ctx, """
            SELECT source_id FROM catalogue
            WHERE source_id >= 2 AND flux >= 3 AND usable = true
            ORDER BY source_id
        """)
        self.assertEqual(result, [{"source_id": 5}])
        self.assertIn((2, None, "source_id"), reader.ranges, msg=reader.offered)
        pushed = [expr.lower() for _, filters, _ in reader.scans for expr in filters]
        self.assertTrue(any("flux" in expr for expr in pushed), pushed)
        self.assertFalse(any("usable" in expr for expr in pushed), pushed)
        self.assertTrue(any("usable" in expr.lower() for expr in reader.offered), reader.offered)

    def test_limit(self):
        reader = IndexedReader(RECORDS)
        self.ctx.register_table("catalogue", reader)
        result = query(self.ctx, "SELECT source_id FROM catalogue LIMIT 2")
        self.assertEqual(len(result), 2)
        self.assertEqual(len({row["source_id"] for row in result}), 2)
        self.assertIn(2, [limit for _, _, limit in reader.scans], msg=reader.scans)

    def test_supported_schema_and_row_forms(self):
        cases = [
            ({"v": "int"}, {"v": 7}, [7]),
            ([{"name": "v", "type": "long"}], [{"v": 7}, {}, {"v": None}], [7, None, None]),
            ([("v", "int64")], ([7],), [7]),
            ((("v", "int64"),), ListLike(), [7]),
            (pa.schema([("v", pa.int64())]), pa.table({"v": [7]}), [7]),
            ({"v": "int"}, None, []),
            ({"v": "int"}, [], []),
        ]
        for i, (schema, records, expected) in enumerate(cases):
            with self.subTest(case=i):
                name = f"sample_{i}"
                self.ctx.register_table(name, RowsReader(records, schema))
                self.assertCountEqual([r["v"] for r in query(self.ctx, f"SELECT v FROM {name}")],
                                      expected)

    def test_arrow_types_and_coercions(self):
        schema = dict(i="int32", j="int64", x="float32", y="double", b="boolean", s="utf8")
        self.ctx.register_table("typed", RowsReader([("4", 6, 1.5, "2.75", "true", 9)], schema))
        batch, = self.ctx.sql("SELECT * FROM typed").collect()
        self.assertEqual(batch.schema.types,
                         [pa.int32(), pa.int64(), pa.float32(), pa.float64(), pa.bool_(), pa.string()])
        self.assertEqual(batch.to_pylist(), [dict(i=4, j=6, x=1.5, y=2.75, b=True, s="9")])

    def test_base_defaults(self):
        base = PythonTableProvider()
        self.assertEqual(base.supports_filters_pushdown(["x", "y"]), ["Unsupported"] * 2)
        for hook in (base.constraints, base.statistics, base.get_table_definition):
            self.assertIsNone(hook())
        for hook, args in [(base.schema, ()), (base.rows, ()), (base.scan, ()),
                           (base.index_lookup, ([1],)), (base.index_range_scan, (1, 2, "id"))]:
            with self.subTest(hook=hook.__name__), self.assertRaises(NotImplementedError):
                hook(*args)

    def test_invalid_schema_and_rows(self):
        with self.assertRaises((TypeError, ImportError)) as caught:
            self.ctx.register_table("bad_schema", RowsReader([], [{"name": "id"}]))

        error = caught.exception
        if isinstance(error, ImportError):
            error = error.__cause__

        self.assertIsInstance(error, TypeError)
        self.assertEqual(str(error), "schema entry missing 'type'")

    def test_invalid_pushdown_response(self):
        class InvalidReader(IndexedReader):
            def supports_filters_pushdown(self, filters):
                return []

        self.ctx.register_table("invalid", InvalidReader(RECORDS))
        with self.assertRaisesRegex(Exception, "matching the filter count"):
            query(self.ctx, "SELECT galaxy FROM invalid WHERE source_id = 1")


if __name__ == "__main__":
    unittest.main(verbosity=2)