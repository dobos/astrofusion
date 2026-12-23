"""Shared Flight SQL test client and in-memory server."""
import unittest
from unittest.mock import create_autospec

import pyarrow as pa
import pyarrow.flight as flight
from datafusion import SessionContext
from google.protobuf.any_pb2 import Any

from flight_sql.handlers.prepared_statement_handler import PreparedStatementHandler
from flight_sql.proto import FlightSql_pb2 as sql
from flight_sql.protocol import pack_message
from flight_sql.server import FlightLakeServer
from flight_sql.tickets import TicketRegistry
from services.metadata_service import MetadataService
from services.query_service import QueryService


def descriptor(command):
    return flight.FlightDescriptor.for_command(pack_message(command))


def query(handle):
    return descriptor(sql.CommandPreparedStatementQuery(prepared_statement_handle=handle))


class Loopback(unittest.TestCase):
    """Run each test against an isolated FlightLakeServer on an ephemeral port."""

    def setUp(self):
        super().setUp()
        self.ctx = SessionContext()
        self.metadata = create_autospec(MetadataService, instance=True, spec_set=True)
        self.ticket_registry = TicketRegistry()
        self.dependencies = {
            "query_service": QueryService(self.ctx),
            "metadata_service": self.metadata,
            "ticket_registry": self.ticket_registry,
            "prepared_statement_handler": PreparedStatementHandler(),
        }
        self.server = FlightLakeServer(location="grpc://127.0.0.1:0", **self.dependencies)
        self.addCleanup(self.server.shutdown)
        self.client = flight.FlightClient(f"grpc://127.0.0.1:{self.server.port}")
        self.addCleanup(self.client.close)
        self.client.wait_for_available(timeout=5)
        self.options = flight.FlightCallOptions(timeout=5)

    def schema(self, desc):
        return self.client.get_schema(desc, options=self.options).schema

    def info(self, desc):
        info = self.client.get_flight_info(desc, options=self.options)
        self.assertEqual(len(info.endpoints), 1)
        self.assertTrue(info.endpoints[0].ticket.ticket)
        return info

    def fetch(self, info):
        ticket = info.endpoints[0].ticket
        table = self.client.do_get(ticket, options=self.options).read_all()
        self.assertEqual(table.schema, info.schema)
        table.validate(full=True)
        return table

    def read_metadata(self, command, expected_schema):
        desc = descriptor(command)
        self.assertEqual(self.schema(desc), expected_schema)
        info = self.info(desc)
        self.assertEqual(info.schema, expected_schema)
        self.assertEqual(info.descriptor.command, desc.command)
        endpoint = info.endpoints[0]
        self.assertEqual(endpoint.ticket.ticket, desc.command)
        self.assertEqual(endpoint.locations, [])
        self.assertEqual(self.metadata.mock_calls, [])
        return self.fetch(info)

    def action(self, name, request):
        action = flight.Action(name, pack_message(request))
        return list(self.client.do_action(action, options=self.options))

    def prepare(self, text):
        request = sql.ActionCreatePreparedStatementRequest(query=text)
        replies = self.action("CreatePreparedStatement", request)
        self.assertEqual(len(replies), 1)
        result = sql.ActionCreatePreparedStatementResult()
        self.assertTrue(Any.FromString(bytes(replies[0].body)).Unpack(result))
        self.assertTrue(result.prepared_statement_handle)
        return result

    def close_statement(self, handle):
        request = sql.ActionClosePreparedStatementRequest(prepared_statement_handle=handle)
        self.assertEqual(self.action("ClosePreparedStatement", request), [])
