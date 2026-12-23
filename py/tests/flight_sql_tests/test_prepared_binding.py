"""One parameter set per completed DoPut, stateful prepared handles."""
from unittest.mock import patch

import pyarrow as pa

from flight_sql.proto import FlightSql_pb2 as sql

if __package__:
    from .support import Loopback, descriptor, query
else:
    from support import Loopback, descriptor, query

ONE = "SELECT CAST(? AS BIGINT) AS v"


class PreparedBindingTest(Loopback):
    def statement(self, text=ONE):
        result = self.prepare(text)
        params = pa.ipc.read_schema(pa.BufferReader(result.parameter_schema))
        self.assertGreater(len(params), 0)
        return result.prepared_statement_handle, params

    def rows(self, handle):
        info = self.info(query(handle))
        self.assertEqual(self.schema(query(handle)), info.schema)
        return self.fetch(info).to_pylist()

    def test_jdbc_values_and_typed_null(self):
        handle, schema = self.statement(
            "SELECT CAST(? AS BIGINT) AS n, CAST(? AS VARCHAR) AS label, "
            "CAST(? AS DOUBLE) AS x, CAST(? AS BOOLEAN) AS flag, CAST(? AS INTEGER) AS i")
        for values in (
            (2**40, "O'Brien ? $1 — M31", 1.25, False, -7),
            (0, "", 0.0, True, 0),
            (None, None, None, None, None),
        ):
            self.bind_row(handle, schema, *values)
            self.assertEqual(self.rows(handle), [dict(zip(("n", "label", "x", "flag", "i"), values))])
        self.close_statement(handle)

    def test_filter_table_and_empty_result(self):
        self.register_stars()
        handle, schema = self.statement(
            "SELECT id FROM stars WHERE flux >= CAST(? AS DOUBLE) ORDER BY id")
        for value, expected in ((2.5, [2, 3]), (5.5, []), (None, [])):
            self.bind_row(handle, schema, value)
            self.assertEqual(self.rows(handle), [{"id": n} for n in expected])

    def test_numbered_parameters_use_ordinal_once(self):
        handle, schema = self.statement(
            "SELECT CAST($2 AS BIGINT) - CAST($1 AS BIGINT) + CAST($2 AS BIGINT) AS v")
        self.bind_row(handle, schema, 3, 10)
        self.assertEqual(self.rows(handle), [{"v": 17}])

    def test_double_digit_ordinals_and_positional_binding(self):
        columns = [f"CAST(${i} AS BIGINT) AS n{i}" for i in range(10, 0, -1)]
        handle, schema = self.statement("SELECT " + ", ".join(columns))
        self.assertEqual(schema.names, [str(i) for i in range(1, 11)])
        renamed = pa.schema([(f"label_{i}", pa.int64()) for i in range(10)])
        self.bind_row(handle, renamed, *range(1, 11))
        self.assertEqual(self.rows(handle), [{f"n{i}": i for i in range(1, 11)}])

    def test_literal_and_bound_text_stay_separate(self):
        handle, schema = self.statement(
            """SELECT '?' AS "literal?", CAST(? AS VARCHAR) AS value_s /* ? */""")
        value = "M31's ? $1 /* note */"
        self.bind_row(handle, schema, value)
        self.assertEqual(self.rows(handle), [{"literal?": "?", "value_s": value}])

    def test_rebinding_and_close_preserve_issued_tickets(self):
        handle, schema = self.statement()
        self.bind_row(handle, schema, 7)
        first = self.info(query(handle))
        self.bind_row(handle, schema, 9)
        second = self.info(query(handle))
        self.assertNotEqual(first.endpoints[0].ticket.ticket, second.endpoints[0].ticket.ticket)
        self.close_statement(handle)
        self.assertEqual(self.fetch(second).to_pylist(), [{"v": 9}])
        self.assertEqual(self.fetch(first).to_pylist(), [{"v": 7}])
        with self.assertRaises(pa.ArrowKeyError):
            self.bind_row(handle, schema, 42)

    def test_independent_handles_and_repeated_execution(self):
        a, schema = self.statement()
        b, other = self.statement()
        self.bind_row(a, schema, 11)
        self.bind_row(b, other, 17)
        for handle, n in ((a, 11), (b, 17), (a, 11)):
            self.assertEqual(self.rows(handle), [{"v": n}])

    def test_wrong_arity_or_type_does_not_replace_binding(self):
        handle, schema = self.statement()
        self.bind_row(handle, schema, 8)
        bad = schema.set(0, pa.field(schema[0].name, pa.string()))
        extra = schema.append(pa.field("extra", pa.int64()))
        for incoming, values in ((bad, ("eight",)), (extra, (1, 2))):
            with self.subTest(schema=incoming), self.assertRaises(pa.ArrowInvalid):
                self.bind_row(handle, incoming, *values)
            self.assertEqual(self.rows(handle), [{"v": 8}])

    def test_planning_failure_preserves_previous_binding(self):
        handle, schema = self.statement()
        self.bind_row(handle, schema, 8)
        service = self.dependencies["query_service"]
        with patch.object(service, "plan", side_effect=pa.ArrowInvalid("Planning failed")):
            with self.assertRaises(pa.ArrowInvalid):
                self.bind_row(handle, schema, 9)
        self.assertEqual(self.rows(handle), [{"v": 8}])

    def test_stream_cardinality_and_atomicity(self):
        handle, schema = self.statement()
        self.bind_row(handle, schema, 6)

        def batch(values):
            return pa.RecordBatch.from_arrays([pa.array(values, type=pa.int64())], schema=schema)

        for batches in ((), (batch([]),), (batch([1, 2]),), (batch([1]), batch([2]))):
            with self.subTest(sizes=[b.num_rows for b in batches]), self.assertRaises(pa.ArrowInvalid):
                self.bind(handle, schema, *batches)
            self.assertEqual(self.rows(handle), [{"v": 6}])
        self.bind(handle, schema, batch([]), batch([13]), batch([]))
        self.assertEqual(self.rows(handle), [{"v": 13}])

    def test_bad_handle_and_zero_parameter_statement(self):
        schema = pa.schema([("1", pa.int64())])
        with self.assertRaises(pa.ArrowKeyError):
            self.bind_row(b"unknown", schema, 1)
        with self.assertRaises(pa.ArrowInvalid):
            self.bind_row(b"", schema, 1)
        handle = self.prepare("SELECT 1 AS v").prepared_statement_handle
        with self.assertRaises(pa.ArrowInvalid):
            self.bind_row(handle, schema, 1)
        self.assertEqual(self.rows(handle), [{"v": 1}])

    def test_update_command_stays_unsupported(self):
        cmd = sql.CommandPreparedStatementUpdate(prepared_statement_handle=b"unavailable")
        with self.assertRaises(NotImplementedError):
            writer, _ = self.client.do_put(descriptor(cmd), pa.schema([("1", pa.int64())]), self.options)
            try:
                writer.done_writing()
            finally:
                writer.close()
