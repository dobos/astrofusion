import unittest
from unittest.mock import Mock

import pyarrow as pa
import pyarrow.flight as flight
from datafusion import SessionContext
from google.protobuf.any_pb2 import Any

from flight_sql.handlers.prepared_statement_handler import PreparedStatementHandler
from flight_sql.proto import FlightSql_pb2 as sql
from flight_sql.protocol import pack_message
from flight_sql.server import FlightLakeServer
from flight_sql.tickets import TicketRegistry
from services.query_service import QueryService


class PreparedTest(unittest.TestCase):
    def setUp(self):
        server = FlightLakeServer(
            "grpc://127.0.0.1:0",
            query_service=QueryService(SessionContext()),
            metadata_service=Mock(),
            ticket_registry=TicketRegistry(),
            prepared_statement_handler=PreparedStatementHandler(),
        )
        self.addCleanup(server.shutdown)
        self.client = flight.FlightClient(f"grpc://127.0.0.1:{server.port}")
        self.addCleanup(self.client.close)

    def action(self, name, request):
        return list(self.client.do_action(flight.Action(name, pack_message(request))))

    def test_keep_alive(self):
        request = sql.ActionCreatePreparedStatementRequest(query="SELECT 'keep alive'")
        result, = self.action("CreatePreparedStatement", request)
        prepared = sql.ActionCreatePreparedStatementResult()
        self.assertTrue(Any.FromString(bytes(result.body)).Unpack(prepared))
        handle = prepared.prepared_statement_handle
        self.assertTrue(handle)
        cmd = sql.CommandPreparedStatementQuery(prepared_statement_handle=handle)
        desc = flight.FlightDescriptor.for_command(pack_message(cmd))
        schema = self.client.get_schema(desc).schema
        self.assertEqual(schema, pa.ipc.read_schema(pa.BufferReader(prepared.dataset_schema)))
        tickets = []
        for _ in range(2):
            info = self.client.get_flight_info(desc)
            ticket = info.endpoints[0].ticket
            tickets.append(ticket.ticket)
            table = self.client.do_get(ticket).read_all()
            self.assertEqual(table.column(0).to_pylist(), ["keep alive"])
        self.assertNotEqual(*tickets)
        close = sql.ActionClosePreparedStatementRequest(prepared_statement_handle=handle)
        self.assertEqual(self.action("ClosePreparedStatement", close), [])
        with self.assertRaises(pa.ArrowKeyError):
            self.client.get_flight_info(desc)

    def test_wrong_action_body(self):
        with self.assertRaises(pa.ArrowInvalid):
            self.action("CreatePreparedStatement", sql.CommandGetCatalogs())

    def test_empty_query(self):
        with self.assertRaises(pa.ArrowInvalid):
            self.action("CreatePreparedStatement", sql.ActionCreatePreparedStatementRequest(query=" "))

    def test_no_transactions(self):
        with self.assertRaises(NotImplementedError):
            self.action("CreatePreparedStatement", sql.ActionCreatePreparedStatementRequest(
                query="SELECT 1", transaction_id=b"transaction"
            ))
