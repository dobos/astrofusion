import pyarrow as pa

from flight_sql.proto import FlightSql_pb2 as sql

if __package__:
    from .support import Loopback, query
else:
    from support import Loopback, query


class PreparedTest(Loopback):
    def test_keep_alive(self):
        prepared = self.prepare("SELECT 'keep alive'")
        handle = prepared.prepared_statement_handle
        desc = query(handle)
        schema = pa.ipc.read_schema(pa.BufferReader(prepared.dataset_schema))
        self.assertEqual(self.schema(desc), schema)
        tickets = []
        for _ in range(2):
            info = self.info(desc)
            self.assertEqual(info.schema, schema)
            tickets.append(info.endpoints[0].ticket.ticket)
            table = self.fetch(info)
            self.assertEqual(table.column(0).to_pylist(), ["keep alive"])
        self.assertNotEqual(*tickets)
        self.close_statement(handle)
        with self.assertRaises(pa.ArrowKeyError):
            self.info(desc)

    def test_wrong_action_body(self):
        with self.assertRaises(pa.ArrowInvalid):
            self.action("CreatePreparedStatement", sql.CommandGetCatalogs())

    def test_empty_query(self):
        with self.assertRaises(pa.ArrowInvalid):
            self.prepare(" ")

    def test_no_transactions(self):
        with self.assertRaises(NotImplementedError):
            self.action("CreatePreparedStatement", sql.ActionCreatePreparedStatementRequest(
                query="SELECT 1", transaction_id=b"transaction"
            ))
