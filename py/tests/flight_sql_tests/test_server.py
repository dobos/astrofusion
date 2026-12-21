import unittest
from unittest.mock import create_autospec
from uuid import uuid4

from google.protobuf.any_pb2 import Any
import pyarrow as pa
import pyarrow.flight as flight

from datafusion import SessionContext
from flight_sql.handlers.prepared_statement_handler import PreparedStatementHandler
from flight_sql.proto import FlightSql_pb2 as sql
from flight_sql.protocol import pack_message, unpack_message
from flight_sql.server import FlightLakeServer
from flight_sql.schemas import (
    FLIGHT_CATALOGS_SCHEMA,
    FLIGHT_DB_SCHEMAS_SCHEMA,
    FLIGHT_FOREIGN_KEYS_SCHEMA,
    FLIGHT_PRIMARY_KEYS_SCHEMA,
    FLIGHT_TABLES_SCHEMA,
    FLIGHT_TABLES_WITH_SCHEMA,
    FLIGHT_TABLE_TYPES_SCHEMA,
)
from flight_sql.tickets import TicketRegistry
from services.query_service import QueryService
from services.metadata_service import (
    CatalogMetadata,
    MetadataService,
    SchemaDiscoveryMetadata,
    TableDiscoveryMetadata,
)


class _FlightServerFixture(unittest.TestCase):
    """Give each test class its own server, dependencies and loopback client."""

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.ctx = SessionContext()
        cls.query_service = QueryService(cls.ctx)
        cls.metadata = create_autospec(MetadataService, instance=True, spec_set=True)
        cls.ticket_registry = TicketRegistry()
        cls.prepared_statement_handler = PreparedStatementHandler()

        cls.server = FlightLakeServer(
            location="grpc://127.0.0.1:0",
            query_service=cls.query_service,
            metadata_service=cls.metadata,
            ticket_registry=cls.ticket_registry,
            prepared_statement_handler=cls.prepared_statement_handler,
        )
        cls.addClassCleanup(cls.server.shutdown)

        cls.client = flight.FlightClient(f"grpc://127.0.0.1:{cls.server.port}")
        cls.addClassCleanup(cls.client.close)
        cls.client.wait_for_available(timeout=5)
        cls.options = flight.FlightCallOptions(timeout=5)

    def setUp(self):
        super().setUp()
        self.metadata.reset_mock(return_value=True, side_effect=True)


class FlightLakeServerTest(_FlightServerFixture):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        # A table registered after server startup must be visible to the
        # injected QueryService through the same DataFusion context.
        batch = pa.record_batch({
            "id": [1, 2, 3],
            "name": ["M31", "M32", "NGC6822"],
        })
        cls.ctx.register_record_batches("test_table", [[batch]])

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
        info = self.request_flight_info("SELECT id, name FROM test_table ORDER BY id")
        result = self.client.do_get(
            info.endpoints[0].ticket, options=self.options
        ).read_all()
        self.assertEqual(result.column("id").to_pylist(), [1, 2, 3])
        self.assertEqual(result.column("name").to_pylist(), ["M31", "M32", "NGC6822"])

    def test_registered_table_accessible(self):
        info = self.request_flight_info("SELECT COUNT(*) AS row_count FROM test_table")
        result = self.client.do_get(
            info.endpoints[0].ticket, options=self.options
        ).read_all()
        self.assertEqual(result.to_pylist(), [{"row_count": 3}])

    def test_injected_ticket_registry_stores_query(self):
        info = self.request_flight_info("SELECT id FROM test_table")
        ticket = unpack_message(info.endpoints[0].ticket.ticket)
        registered = self.ticket_registry.get(ticket.statement_handle)
        self.assertIsNotNone(registered)
        self.assertEqual(registered.schema, info.schema)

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

        ticket = unpack_message(info.endpoints[0].ticket.ticket)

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

        command = unpack_message(info.descriptor.command)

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

    def test_get_schema_statement(self):
        descriptor = flight.FlightDescriptor.for_command(
            pack_message(sql.CommandStatementQuery(query="SELECT name FROM test_table"))
        )
        result = self.client.get_schema(descriptor, options=self.options)
        self.assertEqual(result.schema.names, ["name"])

    def test_get_schema_rejects_invalid_descriptors(self):
        for descriptor in (
            flight.FlightDescriptor.for_path("test_table"),
            flight.FlightDescriptor.for_command(b""),
            flight.FlightDescriptor.for_command(b"\xff"),
            flight.FlightDescriptor.for_command(pack_message(
                sql.TicketStatementQuery(statement_handle=b"not-a-command")
            )),
            flight.FlightDescriptor.for_command(pack_message(
                sql.CommandStatementQuery(query="  ")
            )),
        ):
            with self.subTest(descriptor=descriptor):
                with self.assertRaises(pa.ArrowInvalid):
                    self.client.get_schema(descriptor, options=self.options)

    def test_statement_query_stream(self):
        info = self.request_flight_info(
            "SELECT name FROM test_table WHERE id > 1 ORDER BY id"
        )
        result = self.client.do_get(
            info.endpoints[0].ticket, options=self.options
        ).read_all()
        self.assertEqual(result.schema, info.schema)
        self.assertEqual(result.column("name").to_pylist(), ["M32", "NGC6822"])

    def test_do_get_rejects_invalid_tickets(self):
        for payload in (
            b"",
            b"\xff",
            pack_message(sql.CommandStatementQuery(query="SELECT 1")),
            pack_message(sql.TicketStatementQuery(statement_handle=b"")),
        ):
            with self.subTest(payload=payload):
                with self.assertRaises(pa.ArrowInvalid):
                    self.client.do_get(
                        flight.Ticket(payload), options=self.options
                    ).read_all()

    def test_unknown_statement_handle(self):
        ticket = flight.Ticket(pack_message(
            sql.TicketStatementQuery(statement_handle=uuid4().bytes)
        ))
        with self.assertRaises(pa.ArrowKeyError):
            self.client.do_get(ticket, options=self.options).read_all()

    def test_descriptor_rejects_missing_type_and_statement_ticket(self):
        for payload in (
            Any(value=b"missing type").SerializeToString(),
            pack_message(sql.TicketStatementQuery(statement_handle=b"test")),
        ):
            with self.subTest(payload=payload):
                descriptor = flight.FlightDescriptor.for_command(payload)
                with self.assertRaises(pa.ArrowInvalid):
                    self.client.get_flight_info(descriptor, options=self.options)

    def test_constructor_requires_all_dependencies(self):
        dependencies = {
            "query_service": self.query_service,
            "metadata_service": self.metadata,
            "ticket_registry": self.ticket_registry,
        }
        for missing in dependencies:
            with self.subTest(missing=missing):
                kwargs = dependencies.copy()
                del kwargs[missing]
                with self.assertRaisesRegex(TypeError, missing):
                    server = FlightLakeServer(location="grpc://127.0.0.1:0", **kwargs)
                    self.addCleanup(server.shutdown)

    def test_rejects_unsupported_commands(self):
        unknown = Any(type_url="type.googleapis.com/example.Unknown")
        descriptor = flight.FlightDescriptor.for_command(unknown.SerializeToString())
        with self.assertRaises(pa.ArrowNotImplementedError):
            self.client.get_flight_info(descriptor, options=self.options)

    def test_rejects_transactions(self):
        command = sql.CommandStatementQuery(query="SELECT 1", transaction_id=b"txn")
        descriptor = flight.FlightDescriptor.for_command(pack_message(command))
        for rpc in (self.client.get_flight_info, self.client.get_schema):
            with self.subTest(rpc=rpc):
                with self.assertRaises(pa.ArrowNotImplementedError):
                    rpc(descriptor, options=self.options)


class FlightSQLMetadataServerTest(_FlightServerFixture):
    """Exercise Flight RPCs with a real handler and a mocked PostgreSQL service."""

    def read_metadata(self, command, expected_schema):
        payload = pack_message(command)
        descriptor = flight.FlightDescriptor.for_command(payload)
        advertised = self.client.get_schema(descriptor, options=self.options)
        info = self.client.get_flight_info(descriptor, options=self.options)

        self.assertEqual(advertised.schema, expected_schema)
        self.assertEqual(info.schema, expected_schema)
        self.assertEqual(info.descriptor.command, payload)
        self.assertEqual(len(info.endpoints), 1)
        endpoint = info.endpoints[0]
        self.assertEqual(endpoint.ticket.ticket, payload)
        self.assertEqual(endpoint.locations, [])
        self.assertEqual(self.metadata.mock_calls, [])

        result = self.client.do_get(endpoint.ticket, options=self.options).read_all()
        self.assertEqual(result.schema, expected_schema)
        return result

    def test_catalog_discovery(self):
        self.metadata.list_catalogs.return_value = [
            CatalogMetadata(uuid4(), "astronomy", "Observations")
        ]
        result = self.read_metadata(sql.CommandGetCatalogs(), FLIGHT_CATALOGS_SCHEMA)
        self.assertEqual(result.to_pylist(), [{"catalog_name": "astronomy"}])
        self.metadata.list_catalogs.assert_called_once_with()

    def test_schema_discovery(self):
        self.metadata.discover_schemas.return_value = [
            SchemaDiscoveryMetadata("astronomy", "galaxies")
        ]
        command = sql.CommandGetDbSchemas(
            catalog="astronomy", db_schema_filter_pattern="gal%"
        )
        result = self.read_metadata(command, FLIGHT_DB_SCHEMAS_SCHEMA)
        self.assertEqual(
            result.to_pylist(),
            [{"catalog_name": "astronomy", "db_schema_name": "galaxies"}],
        )
        self.metadata.discover_schemas.assert_called_once_with(
            catalog="astronomy", schema_pattern="gal%"
        )

    def test_table_discovery_without_column_schema(self):
        self.metadata.discover_tables.return_value = [
            TableDiscoveryMetadata("astronomy", "galaxies", "m31", "TABLE")
        ]
        result = self.read_metadata(sql.CommandGetTables(), FLIGHT_TABLES_SCHEMA)
        self.assertEqual(result.to_pylist(), [{
            "catalog_name": "astronomy",
            "db_schema_name": "galaxies",
            "table_name": "m31",
            "table_type": "TABLE",
        }])
        self.metadata.discover_tables.assert_called_once_with(
            catalog=None, schema_pattern=None, table_pattern=None, table_types=[]
        )

    def test_table_discovery_with_column_schema(self):
        schema = pa.schema(
            [pa.field("ra", pa.float64(), metadata={b"unit": b"deg"})],
            metadata={b"dataset": b"m31"},
        )
        self.metadata.discover_tables.return_value = [
            TableDiscoveryMetadata("astronomy", "galaxies", "m31", "TABLE", schema)
        ]
        command = sql.CommandGetTables(
            catalog="astronomy",
            db_schema_filter_pattern="gal%",
            table_name_filter_pattern="m__",
            table_types=["TABLE", "VIEW"],
            include_schema=True,
        )
        result = self.read_metadata(command, FLIGHT_TABLES_WITH_SCHEMA)
        self.assertEqual(result.num_rows, 1)
        self.assertEqual(result.column("table_name")[0].as_py(), "m31")
        raw_schema = result.column("table_schema")[0].as_py()
        decoded = pa.ipc.read_schema(pa.BufferReader(raw_schema))
        self.assertTrue(decoded.equals(schema, check_metadata=True))
        self.metadata.discover_tables.assert_called_once_with(
            catalog="astronomy", schema_pattern="gal%", table_pattern="m__",
            table_types=["TABLE", "VIEW"],
        )

    def test_explicit_empty_catalog_and_empty_result(self):
        self.metadata.discover_tables.return_value = []
        command = sql.CommandGetTables(catalog="", include_schema=True)
        result = self.read_metadata(command, FLIGHT_TABLES_WITH_SCHEMA)
        self.assertEqual(result.num_rows, 0)
        self.metadata.discover_tables.assert_called_once_with(
            catalog="", schema_pattern=None, table_pattern=None, table_types=[]
        )

    def test_table_types(self):
        result = self.read_metadata(sql.CommandGetTableTypes(), FLIGHT_TABLE_TYPES_SCHEMA)
        self.assertEqual(result.to_pylist(), [{"table_type": "TABLE"}])
        self.assertEqual(self.metadata.mock_calls, [])

    def test_key_discovery(self):
        for command, expected in (
            (sql.CommandGetPrimaryKeys(table="m31"), FLIGHT_PRIMARY_KEYS_SCHEMA),
            (sql.CommandGetImportedKeys(table="m31"), FLIGHT_FOREIGN_KEYS_SCHEMA),
            (sql.CommandGetExportedKeys(table="m31"), FLIGHT_FOREIGN_KEYS_SCHEMA),
            (
                sql.CommandGetCrossReference(pk_table="m31", fk_table="m32"),
                FLIGHT_FOREIGN_KEYS_SCHEMA,
            ),
        ):
            with self.subTest(command=type(command).__name__):
                self.assertEqual(self.read_metadata(command, expected).num_rows, 0)
                self.assertEqual(self.metadata.mock_calls, [])

    def test_query_and_discovery_on_same_server(self):
        descriptor = flight.FlightDescriptor.for_command(
            pack_message(sql.CommandStatementQuery(query="SELECT 42 AS answer"))
        )
        info = self.client.get_flight_info(descriptor, options=self.options)
        ticket = info.endpoints[0].ticket
        self.assertIsInstance(unpack_message(ticket.ticket), sql.TicketStatementQuery)

        self.metadata.list_catalogs.return_value = []
        self.read_metadata(sql.CommandGetCatalogs(), FLIGHT_CATALOGS_SCHEMA)
        result = self.client.do_get(ticket, options=self.options).read_all()
        self.assertEqual(result.to_pylist(), [{"answer": 42}])
        self.metadata.list_catalogs.assert_called_once_with()


if __name__ == "__main__":
    unittest.main(verbosity=2)
