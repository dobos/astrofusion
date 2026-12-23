"""Preparation and SQL marker handling, independent of successful DoPut."""
import pyarrow as pa

from flight_sql.proto import FlightSql_pb2 as sql

if __package__:
    from .support import Loopback, descriptor, query
else:
    from support import Loopback, descriptor, query


class PreparedParametersTest(Loopback):
    def check_types(self, text, *types):
        result = self.prepare(text)
        handle = result.prepared_statement_handle
        self.assertTrue(result.parameter_schema, "Expected IPC parameter_schema")
        schema = pa.ipc.read_schema(pa.BufferReader(result.parameter_schema))
        self.assertEqual(schema.types, list(types))
        self.assertTrue(all(f.nullable for f in schema))
        self.assertEqual(schema.names, [str(i + 1) for i in range(len(types))])
        output = pa.ipc.read_schema(pa.BufferReader(result.dataset_schema))
        self.assertEqual(self.schema(query(handle)), output)
        with self.assertRaises(pa.ArrowInvalid):
            self.info(query(handle))
        self.close_statement(handle)
        return output

    def test_jdbc_order_types_and_unbound_schema(self):
        output = self.check_types(
            "SELECT CAST(? AS BIGINT) AS num, CAST(? AS VARCHAR) AS label, "
            "CAST(? AS DOUBLE) AS value_d, CAST(? AS BOOLEAN) AS flag, CAST(? AS INTEGER) AS n",
            pa.int64(), pa.string(), pa.float64(), pa.bool_(), pa.int32())
        self.assertEqual(output.names, ["num", "label", "value_d", "flag", "n"])
        self.assertEqual(output.types[0], pa.int64())

    def test_quoted_markers_and_comments(self):
        self.check_types(
            """SELECT 'it''s ? $2' AS "what?", /* ? $3 */ CAST(? AS BIGINT) AS n -- ? $5
            """, pa.int64())

    def test_numbered_reuse_and_out_of_order(self):
        self.check_types(
            "SELECT CAST($2 AS DOUBLE) AS d, CAST($1 AS BIGINT) AS n, CAST($1 AS BIGINT) AS m",
            pa.int64(), pa.float64())

    def test_cast_with_whitespace_and_comments(self):
        self.check_types(
            'SELECT cAsT ( /* $4 */ ? AS integer ) AS "a""?b", '
            'CAST(\n?\nAS DOUBLE) AS value_d',
            pa.int32(), pa.float64(),
        )

    def test_invalid_or_ambiguous_marker_contract(self):
        for text in (
            "SELECT CAST($0 AS BIGINT)", "SELECT CAST($2 AS BIGINT)",
            "SELECT CAST($1 AS BIGINT), CAST(? AS INTEGER)",
            "SELECT CAST($1 AS BIGINT), CAST($1 AS BOOLEAN)",
            "SELECT CAST(? + 1 AS BIGINT)",
            "SELECT CAST(? AS DATE)",
            "SELECT CAST($name AS INTEGER)",
            "SELECT ? AS unknown_type",
        ):
            with self.subTest(text=text), self.assertRaises(pa.ArrowInvalid):
                self.prepare(text)

    def test_plain_statement_cannot_supply_parameters(self):
        for marker in ("?", "$1"):
            desc = descriptor(sql.CommandStatementQuery(query=f"SELECT CAST({marker} AS BIGINT) AS n"))
            for rpc in (self.schema, self.info):
                with self.subTest(marker=marker, rpc=rpc), self.assertRaises(pa.ArrowInvalid):
                    rpc(desc)
        direct = descriptor(sql.CommandStatementQuery(query="SELECT '?' AS mark"))
        self.assertEqual(self.fetch(self.info(direct)).to_pylist(), [{"mark": "?"}])
