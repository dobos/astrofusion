import unittest

import pyarrow as pa
from datafusion import SessionContext
from datafusion_py_reader import PythonTableProvider


SCHEMA = pa.schema([("source_id", pa.int64()), ("galaxy", pa.string())])


class BatchReader(PythonTableProvider):
    def __init__(self, batches):
        self.batches = batches

    def schema(self):
        return SCHEMA

    def scan(self, projection=None, filters=None, limit=None):
        return self.batches()


class BatchScanTest(unittest.TestCase):
    def register(self, batches):
        ctx = SessionContext()
        ctx.register_table("sources", BatchReader(batches))
        return ctx

    def test_multiple_batches_and_repeat_scan(self):
        def batches():
            yield pa.record_batch([[1], ["M31"]], schema=SCHEMA)
            yield pa.record_batch([[2], ["NGC6822"]], schema=SCHEMA)

        ctx = self.register(batches)
        for _ in range(2):
            result = ctx.sql("SELECT galaxy FROM sources ORDER BY source_id").to_pylist()
            self.assertEqual(result, [{"galaxy": "M31"}, {"galaxy": "NGC6822"}])

    def test_empty_iterator(self):
        ctx = self.register(lambda: iter(()))
        self.assertEqual(ctx.sql("SELECT count(*) AS n FROM sources").to_pylist(), [{"n": 0}])

    def test_wrong_schema(self):
        ctx = self.register(lambda: iter([pa.record_batch({"wrong": [1]})]))
        with self.assertRaisesRegex(Exception, "schema mismatch"):
            ctx.sql("SELECT * FROM sources").collect()

    def test_later_iterator_error(self):
        def batches():
            yield pa.record_batch([[1], ["M31"]], schema=SCHEMA)
            raise ValueError("second batch failed")

        ctx = self.register(batches)
        with self.assertRaisesRegex(Exception, "second batch failed"):
            ctx.sql("SELECT * FROM sources").collect()


if __name__ == "__main__":
    unittest.main()
