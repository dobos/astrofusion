from unittest.mock import patch

import pyarrow as pa
import pyarrow.flight as flight

from flight_sql.proto import FlightSql_pb2 as sql
from flight_sql.protocol import pack_message, unpack_message

if __package__:
    from .support import Loopback, descriptor, query
else:
    from support import Loopback, descriptor, query


class PreparedTest(Loopback):
    def test_advertised_actions(self):
        names = [action.type for action in self.client.list_actions(options=self.options)]
        for action in ("CreatePreparedStatement", "ClosePreparedStatement"):
            self.assertEqual(names.count(action), 1)

    def test_keep_alive(self):
        prepared = self.prepare("SELECT 'keep alive'")
        self.assertEqual(pa.ipc.read_schema(pa.BufferReader(prepared.parameter_schema)), pa.schema([]))
        handle = prepared.prepared_statement_handle
        desc = query(handle)
        schema = pa.ipc.read_schema(pa.BufferReader(prepared.dataset_schema))
        self.assertEqual(self.schema(desc), schema)
        tickets = []
        for _ in range(2):
            info = self.info(desc)
            self.assertEqual(info.schema, schema)
            ticket = unpack_message(info.endpoints[0].ticket.ticket)
            self.assertIsInstance(ticket, sql.TicketStatementQuery)
            self.assertTrue(ticket.statement_handle)
            self.assertNotEqual(ticket.statement_handle, handle)
            tickets.append(ticket.statement_handle)
            table = self.fetch(info)
            self.assertEqual(table.column(0).to_pylist(), ["keep alive"])
        self.assertNotEqual(*tickets)
        self.close_statement(handle)
        with self.assertRaises(pa.ArrowKeyError):
            self.info(desc)

    def test_close_only_invalidates_one_statement(self):
        first = self.prepare("SELECT 1 AS n").prepared_statement_handle
        second = self.prepare("SELECT 1 AS n").prepared_statement_handle
        self.assertNotEqual(first, second)
        pending = self.info(query(first))
        self.close_statement(first)
        for rpc in (self.schema, self.info):
            with self.subTest(rpc=rpc), self.assertRaises(pa.ArrowKeyError):
                rpc(query(first))
        self.assertEqual(self.fetch(pending).to_pylist(), [{"n": 1}])
        self.assertEqual(self.fetch(self.info(query(second))).to_pylist(), [{"n": 1}])
        self.close_statement(second)

    def test_idle_expiry_refreshes_on_use(self):
        with patch("flight_sql.handlers.prepared_statement_handler.monotonic") as clock:
            clock.return_value = 0
            handle = self.prepare("SELECT 1 AS n").prepared_statement_handle
            clock.return_value = 800
            self.schema(query(handle))
            clock.return_value = 1600
            pending = self.info(query(handle))
            clock.return_value = 2500
            with self.assertRaises(pa.ArrowKeyError):
                self.schema(query(handle))
        self.assertEqual(self.fetch(pending).to_pylist(), [{"n": 1}])

    def test_malformed_handles_and_ticket_confusion(self):
        with self.assertRaises(pa.ArrowInvalid):
            self.info(query(b""))
        with self.assertRaises(pa.ArrowInvalid):
            self.close_statement(b"")
        with self.assertRaises(pa.ArrowKeyError):
            self.schema(query(b"unknown"))
        handle = self.prepare("SELECT 1").prepared_statement_handle
        with self.assertRaises(pa.ArrowInvalid):
            self.client.do_get(flight.Ticket(query(handle).command), self.options).read_all()
        with self.assertRaises(pa.ArrowKeyError):
            ticket = flight.Ticket(pack_message(sql.TicketStatementQuery(statement_handle=handle)))
            self.client.do_get(ticket, self.options).read_all()
        self.close_statement(handle)

    def test_wrong_action_body(self):
        with self.assertRaises(pa.ArrowInvalid):
            self.action("CreatePreparedStatement", sql.CommandGetCatalogs())
        with self.assertRaises(pa.ArrowInvalid):
            self.action("ClosePreparedStatement", sql.ActionCreatePreparedStatementRequest(query="SELECT 1"))
        with self.assertRaises(pa.ArrowInvalid):
            action = flight.Action("CreatePreparedStatement", b"\xff")
            list(self.client.do_action(action, options=self.options))

    def test_read_only_and_plain_sql(self):
        self.register_stars()
        for text in ("CREATE TABLE forbidden (x INT)", "DELETE FROM stars",
                     "DELETE FROM stars WHERE id = CAST(? AS BIGINT)"):
            with self.subTest(text=text), self.assertRaises(pa.ArrowInvalid):
                self.prepare(text)
        direct = descriptor(sql.CommandStatementQuery(query="SELECT count(*) AS n FROM stars"))
        self.assertEqual(self.fetch(self.info(direct)).to_pylist(), [{"n": 3}])

    def test_empty_query(self):
        with self.assertRaises(pa.ArrowInvalid):
            self.prepare(" ")

    def test_no_transactions(self):
        with self.assertRaises(NotImplementedError):
            self.action("CreatePreparedStatement", sql.ActionCreatePreparedStatementRequest(
                query="SELECT 1", transaction_id=b"transaction"
            ))
