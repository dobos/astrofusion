import unittest
import pyarrow as pa
import pyarrow.flight as flight

from datafusion import SessionContext
from flight_sql.proto import FlightSql_pb2 as sql
from flight_sql.protocol import pack_message, unpack_message
from flight_sql.server import FlightSQLServer

class FlightSQLServerTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        # Create the shared DataFusion context.
        cls.ctx = SessionContext()

        # Register a small test table.
        batch = pa.record_batch({
            "id": [1, 2, 3],
            "name": ["M31", "M32", "NGC6822"],
        })

        cls.ctx.register_record_batches(
            "test_table",
            [[batch]],
        )

        # Let the OS assign an available port.
        cls.server = FlightSQLServer(
            ctx=cls.ctx,
            location="grpc://127.0.0.1:0",
        )

        cls.addClassCleanup(cls.server.shutdown)

        # Initialize the external Flight client.
        cls.client = flight.FlightClient(
            f"grpc://127.0.0.1:{cls.server.port}"
        )

        cls.addClassCleanup(cls.client.close)

        cls.client.wait_for_available(timeout=5)

        cls.options = flight.FlightCallOptions(
            timeout=5
        )

    def request_flight_info(self, query: str) -> flight.FlightInfo:
        command = sql.CommandStatementQuery(query=query)

        descriptor = flight.FlightDescriptor.for_command(
            pack_message(command)
        )

        return self.client.get_flight_info(
            descriptor,
            options=self.options,
        )

    def test_server_started(self):
        self.assertGreater(self.server.port, 0)
        self.assertLessEqual(self.server.port, 65535)

    def test_shared_session_context(self):
        self.assertIs(
            self.server.ctx,
            self.ctx,
        )

    def test_registered_table_accessible(self):
        result = self.server.ctx.sql(
            "SELECT COUNT(*) AS row_count FROM test_table"
        ).collect()

        self.assertEqual(
            result[0].column(0)[0].as_py(),
            3,
        )

    def test_client_connection(self):
        self.client.wait_for_available(timeout=5)

    def test_list_actions(self):
        actions = list(
            self.client.list_actions(
                options=self.options
            )
        )

        action_names = set()

        for action in actions:
            self.assertIsInstance(
                action,
                flight.ActionType,
            )

            self.assertIsInstance(action.type, str)
            self.assertTrue(action.type.strip())

            self.assertIsInstance(
                action.description,
                str,
            )

            # Action names must be unique.
            self.assertNotIn(
                action.type,
                action_names,
            )

            action_names.add(action.type)

    # --------------------------------------------------
    # GetFlightInfo: SQL query planning
    # --------------------------------------------------

    def test_get_flight_info_constant(self):
        info = self.request_flight_info(
            "SELECT 1 AS test"
        )

        self.assertIsInstance(info, flight.FlightInfo)
        self.assertEqual(info.schema.names, ["test"])
        self.assertEqual(
            info.schema.field("test").type,
            pa.int64(),
        )

    def test_get_flight_info_table_scan(self):
        info = self.request_flight_info(
            "SELECT * FROM test_table"
        )

        self.assertEqual(
            info.schema.names,
            ["id", "name"],
        )

    def test_get_flight_info_projection(self):
        info = self.request_flight_info(
            "SELECT name FROM test_table"
        )

        self.assertEqual(info.schema.names, ["name"])

    def test_get_flight_info_filter_and_limit(self):
        info = self.request_flight_info(
            """
            SELECT id, name
            FROM test_table
            WHERE id > 1
            LIMIT 1
            """
        )

        self.assertEqual(
            info.schema.names,
            ["id", "name"],
        )

    def test_get_flight_info_aggregation(self):
        info = self.request_flight_info(
            """
            SELECT COUNT(*) AS row_count
            FROM test_table
            """
        )

        self.assertEqual(
            info.schema.names,
            ["row_count"],
        )

        self.assertEqual(
            info.schema.field("row_count").type,
            pa.int64(),
        )

    def test_get_flight_info_join(self):
        info = self.request_flight_info(
            """
            SELECT
                a.id,
                a.name AS left_name,
                b.name AS right_name
            FROM test_table a
            JOIN test_table b
                ON a.id = b.id
            """
        )

        self.assertEqual(
            info.schema.names,
            ["id", "left_name", "right_name"],
        )

    # --------------------------------------------------
    # GetFlightInfo: endpoint and ticket generation
    # --------------------------------------------------

    def test_get_flight_info_endpoint(self):
        info = self.request_flight_info(
            "SELECT * FROM test_table"
        )

        self.assertGreaterEqual(
            len(info.endpoints),
            1,
        )

        for endpoint in info.endpoints:
            self.assertIsInstance(
                endpoint,
                flight.FlightEndpoint,
            )

            self.assertIsInstance(
                endpoint.ticket,
                flight.Ticket,
            )

            self.assertTrue(endpoint.ticket.ticket)

    def test_get_flight_info_ticket(self):
        info = self.request_flight_info(
            "SELECT * FROM test_table"
        )

        ticket = unpack_message(
            info.endpoints[0].ticket.ticket,
            sql.TicketStatementQuery,
        )

        self.assertIsInstance(
            ticket,
            sql.TicketStatementQuery,
        )

        self.assertTrue(ticket.statement_handle)

    def test_get_flight_info_unique_tickets(self):
        info_a = self.request_flight_info("SELECT 1")
        info_b = self.request_flight_info("SELECT 1")

        self.assertNotEqual(
            info_a.endpoints[0].ticket.ticket,
            info_b.endpoints[0].ticket.ticket,
        )

    def test_get_flight_info_descriptor(self):
        query = "SELECT * FROM test_table"

        info = self.request_flight_info(query)

        self.assertEqual(
            info.descriptor.descriptor_type,
            flight.DescriptorType.CMD,
        )

        command = unpack_message(
            info.descriptor.command,
            sql.CommandStatementQuery,
        )

        self.assertEqual(command.query, query)

    # --------------------------------------------------
    # GetFlightInfo: invalid requests
    # --------------------------------------------------

    def test_get_flight_info_invalid_sql(self):
        with self.assertRaises(pa.ArrowInvalid):
            self.request_flight_info(
                "SELECT FROM WHERE"
            )

    def test_get_flight_info_unknown_table(self):
        with self.assertRaises(pa.ArrowInvalid):
            self.request_flight_info(
                "SELECT * FROM nonexistent_table"
            )

    def test_get_flight_info_unknown_column(self):
        with self.assertRaises(pa.ArrowInvalid):
            self.request_flight_info(
                "SELECT nonexistent_column FROM test_table"
            )

    def test_get_flight_info_empty_query(self):
        with self.assertRaises(pa.ArrowInvalid):
            self.request_flight_info("")

    def test_get_flight_info_invalid_descriptor(self):
        descriptor = flight.FlightDescriptor.for_path(
            "test_table"
        )

        with self.assertRaises(pa.ArrowInvalid):
            self.client.get_flight_info(
                descriptor,
                options=self.options,
            )

    def test_get_flight_info_malformed_command(self):
        descriptor = flight.FlightDescriptor.for_command(
            b"\xff\xff\xff"
        )

        with self.assertRaises(pa.ArrowInvalid):
            self.client.get_flight_info(
                descriptor,
                options=self.options,
            )

    # --------------------------------------------------
    # GetFlightInfo: read-only restrictions
    # --------------------------------------------------

    def test_get_flight_info_reject_ddl(self):
        with self.assertRaises(pa.ArrowInvalid):
            self.request_flight_info(
                "CREATE TABLE forbidden_table (id INT)"
            )

    def test_get_flight_info_reject_dml(self):
        with self.assertRaises(pa.ArrowInvalid):
            self.request_flight_info(
                """
                INSERT INTO test_table
                VALUES (4, 'M33')
                """
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)