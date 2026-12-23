"""Check the generated Flight SQL protocol and DataFusion bindings offline."""
import unittest

import pyarrow as pa
from datafusion import SessionContext, SQLOptions

from flight_sql.proto import FlightSql_pb2 as sql


class FlightSQLPreflightTest(unittest.TestCase):
    def test_generated_protocol(self):
        for name in (
            "CommandGetXdbcTypeInfo",
            "CommandPreparedStatementQuery",
            "CommandPreparedStatementUpdate",
            "CommandStatementQuery",
            "TicketStatementQuery",
            "ActionCreatePreparedStatementRequest",
            "ActionCreatePreparedStatementResult",
            "ActionClosePreparedStatementRequest",
            "DoPutPreparedStatementResult",
        ):
            with self.subTest(name=name):
                self.assertTrue(hasattr(sql, name), name)

        self.assertFalse(sql.CommandGetXdbcTypeInfo().HasField("data_type"))
        self.assertTrue(sql.CommandGetXdbcTypeInfo(data_type=0).HasField("data_type"))

    def test_datafusion_typed_binding(self):
        ctx = SessionContext()
        options = (
            SQLOptions()
            .with_allow_ddl(False)
            .with_allow_dml(False)
            .with_allow_statements(False)
        )
        frame = ctx.sql(
            "SELECT CAST($2 AS VARCHAR) AS label, CAST($1 AS BIGINT) AS v, "
            "CAST($1 AS BIGINT) IS NULL AS missing",
            options=options,
            param_values={"1": pa.scalar(None, pa.int64()), "2": pa.scalar("O'Brien ?")},
        )
        self.assertEqual(frame.to_pylist(), [{"label": "O'Brien ?", "v": None, "missing": True}])
