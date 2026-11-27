import unittest

from google.protobuf.any_pb2 import Any
from google.protobuf.message import DecodeError

from flight_sql.protocol import pack_message, unpack_message
from flight_sql.proto import FlightSql_pb2 as sql

class ProtocolTest(unittest.TestCase):

    def test_statement_query_roundtrip(self):
        original = sql.CommandStatementQuery(
            query="SELECT * FROM test_table"
        )

        payload = pack_message(original)

        self.assertIsInstance(payload, bytes)

        decoded = unpack_message(
            payload,
            sql.CommandStatementQuery,
        )

        self.assertEqual(original, decoded)

    def test_ticket_roundtrip(self):
        original = sql.TicketStatementQuery(
            statement_handle=b"test-ticket-123"
        )

        payload = pack_message(original)

        decoded = unpack_message(
            payload,
            sql.TicketStatementQuery,
        )

        self.assertEqual(original, decoded)

    def test_metadata_command_roundtrip(self):
        original = sql.CommandGetTables(
            catalog="astronomy",
            db_schema_filter_pattern="public",
            table_name_filter_pattern="m%",
            include_schema=True,
        )

        payload = pack_message(original)

        decoded = unpack_message(
            payload,
            sql.CommandGetTables,
        )

        self.assertEqual(original, decoded)

    def test_empty_command_roundtrip(self):
        original = sql.CommandGetCatalogs()

        payload = pack_message(original)

        decoded = unpack_message(
            payload,
            sql.CommandGetCatalogs,
        )

        self.assertEqual(original, decoded)

    def test_any_envelope(self):
        command = sql.CommandStatementQuery(
            query="SELECT 1"
        )

        payload = pack_message(command)

        envelope = Any()
        envelope.ParseFromString(payload)

        self.assertEqual(
            envelope.type_url,
            "type.googleapis.com/"
            "arrow.flight.protocol.sql.CommandStatementQuery",
        )

        self.assertTrue(
            envelope.Is(command.DESCRIPTOR)
        )

    def test_incorrect_message_type(self):
        command = sql.CommandStatementQuery(
            query="SELECT 1"
        )

        payload = pack_message(command)

        with self.assertRaises(ValueError):
            unpack_message(
                payload,
                sql.CommandGetCatalogs,
            )

    def test_malformed_payload(self):
        with self.assertRaises(DecodeError):
            unpack_message(
                b"\xff\xff\xff",
                sql.CommandStatementQuery,
            )

    def test_empty_payload(self):
        with self.assertRaises(ValueError):
            unpack_message(
                b"",
                sql.CommandStatementQuery,
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)