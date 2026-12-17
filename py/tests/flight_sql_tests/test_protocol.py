import unittest
from unittest.mock import patch

from google.protobuf.any_pb2 import Any
from google.protobuf.message import DecodeError
from google.protobuf.wrappers_pb2 import StringValue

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
            table_types=["TABLE"],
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

    def test_legacy_message_type_is_ignored(self):
        command = sql.CommandStatementQuery(query="SELECT 1")

        decoded = unpack_message(
            pack_message(command),
            sql.CommandGetCatalogs,
        )

        self.assertIsInstance(decoded, sql.CommandStatementQuery)
        self.assertEqual(decoded, command)

    def test_legacy_message_type_can_be_none(self):
        command = sql.CommandGetCatalogs()
        decoded = unpack_message(pack_message(command), None)

        self.assertIsInstance(decoded, sql.CommandGetCatalogs)
        self.assertEqual(decoded, command)

    def test_all_metadata_command_types_roundtrip(self):
        commands = (
            sql.CommandGetCatalogs(),
            sql.CommandGetDbSchemas(
                catalog="astronomy",
                db_schema_filter_pattern="gal%",
            ),
            sql.CommandGetTables(
                catalog="astronomy",
                db_schema_filter_pattern="gal%",
                table_name_filter_pattern="m__",
                table_types=["TABLE", "VIEW"],
                include_schema=True,
            ),
            sql.CommandGetTableTypes(),
            sql.CommandGetPrimaryKeys(
                catalog="astronomy", db_schema="galaxies", table="m31"
            ),
            sql.CommandGetImportedKeys(
                catalog="astronomy", db_schema="galaxies", table="m31"
            ),
            sql.CommandGetExportedKeys(
                catalog="astronomy", db_schema="galaxies", table="m31"
            ),
            sql.CommandGetCrossReference(
                pk_catalog="astronomy", pk_db_schema="galaxies", pk_table="m31",
                fk_catalog="astronomy", fk_db_schema="galaxies", fk_table="m32",
            ),
        )

        for command in commands:
            with self.subTest(command=type(command).__name__):
                # The dispatcher must use the envelope, not the legacy argument.
                decoded = unpack_message(
                    pack_message(command),
                    sql.CommandStatementQuery,
                )
                self.assertIsInstance(decoded, type(command))
                self.assertEqual(decoded, command)

    def test_optional_field_presence_roundtrip(self):
        for command in (
            sql.CommandGetTables(),
            sql.CommandGetTables(catalog=""),
        ):
            with self.subTest(command=command):
                decoded = unpack_message(pack_message(command), None)

                self.assertEqual(
                    decoded.HasField("catalog"),
                    command.HasField("catalog"),
                )
                self.assertEqual(decoded, command)

    def test_unsupported_message_type(self):
        # A valid Protobuf Any whose message type is not a Flight SQL command.
        envelope = Any()
        envelope.Pack(StringValue(value="unsupported"))
        payload = envelope.SerializeToString()

        with self.assertRaisesRegex(
            NotImplementedError,
            r"Unsupported Flight SQL command: google\.protobuf\.StringValue",
        ):
            unpack_message(payload, sql.CommandStatementQuery)

    def test_unknown_type_url(self):
        envelope = Any(
            type_url="type.googleapis.com/arrow.flight.protocol.sql.UnknownCommand",
            value=b"",
        )

        with self.assertRaisesRegex(NotImplementedError, "UnknownCommand"):
            unpack_message(envelope.SerializeToString(), None)

    def test_malformed_inner_message(self):
        # Valid outer Any, but invalid serialized CommandStatementQuery.
        envelope = Any()
        envelope.Pack(sql.CommandStatementQuery(query="SELECT 1"))
        envelope.value = b"\xff"

        with self.assertRaises(DecodeError):
            unpack_message(envelope.SerializeToString(), None)

    def test_unpack_failure(self):
        # With a known type URL, Unpack normally returns True or raises
        # DecodeError. Mock its false return to exercise the defensive branch.
        command = sql.CommandGetCatalogs()
        payload = pack_message(command)

        with patch("flight_sql.protocol.Any") as any_type:
            envelope = any_type.return_value
            envelope.TypeName.return_value = command.DESCRIPTOR.full_name
            envelope.Unpack.return_value = False

            with self.assertRaisesRegex(ValueError, "Invalid Flight SQL command"):
                unpack_message(payload, None)

            envelope.ParseFromString.assert_called_once_with(payload)
            envelope.Unpack.assert_called_once()

    def test_malformed_payload(self):
        with self.assertRaises(DecodeError):
            unpack_message(
                b"\xff\xff\xff",
                sql.CommandStatementQuery,
            )

    def test_empty_payload(self):
        # An empty payload parses as an empty Any with no recognized type.
        with self.assertRaises(NotImplementedError):
            unpack_message(
                b"",
                sql.CommandStatementQuery,
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)