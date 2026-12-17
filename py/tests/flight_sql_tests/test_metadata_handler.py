import unittest
import uuid
from unittest.mock import create_autospec

import pyarrow as pa

from flight_sql.handlers.metadata_handler import MetadataHandler
from flight_sql.proto import FlightSql_pb2 as sql
from flight_sql.schemas import (
    FLIGHT_CATALOGS_SCHEMA,
    FLIGHT_DB_SCHEMAS_SCHEMA,
    FLIGHT_TABLES_SCHEMA,
    FLIGHT_TABLES_WITH_SCHEMA,
    FLIGHT_TABLE_TYPES_SCHEMA,
    FLIGHT_PRIMARY_KEYS_SCHEMA,
    FLIGHT_FOREIGN_KEYS_SCHEMA,
)
from services.metadata_service import (
    CatalogMetadata,
    MetadataService,
    SchemaDiscoveryMetadata,
    TableDiscoveryMetadata,
)


class MetadataHandlerTest(unittest.TestCase):

    def setUp(self):
        # No PostgreSQL connection is needed for these unit tests.
        self.service = create_autospec(
            MetadataService, instance=True, spec_set=True
        )
        self.handler = MetadataHandler(self.service)

        self.arrow_schema = pa.schema(
            [
                pa.field(
                    "source_id", pa.int64(), nullable=False,
                    metadata={b"unit": b"identifier"},
                ),
                pa.field("ra", pa.float64()),
                pa.field("dec", pa.float64()),
            ],
            metadata={b"dataset": b"astronomy"},
        )

        self.table = TableDiscoveryMetadata(
            catalog_name="astronomy",
            db_schema_name="galaxies",
            table_name="m31",
            table_type="TABLE",
            arrow_schema=self.arrow_schema,
        )

    def assert_response(self, result, schema, rows):
        self.assertIsInstance(result, pa.Table)
        self.assertTrue(result.schema.equals(schema, check_metadata=True))
        self.assertEqual(result.to_pylist(), rows)

    @staticmethod
    def key_commands():
        return (
            (sql.CommandGetPrimaryKeys(table="m31"), FLIGHT_PRIMARY_KEYS_SCHEMA),
            (sql.CommandGetImportedKeys(table="m31"), FLIGHT_FOREIGN_KEYS_SCHEMA),
            (sql.CommandGetExportedKeys(table="m31"), FLIGHT_FOREIGN_KEYS_SCHEMA),
            (
                sql.CommandGetCrossReference(pk_table="m31", fk_table="m32"),
                FLIGHT_FOREIGN_KEYS_SCHEMA,
            ),
        )

    # --------------------------------------------------
    # Command dispatch and response schemas
    # --------------------------------------------------

    def test_supports_metadata_commands(self):
        commands = (
            sql.CommandGetCatalogs(),
            sql.CommandGetDbSchemas(),
            sql.CommandGetTables(),
            sql.CommandGetTableTypes(),
            *(command for command, _ in self.key_commands()),
        )

        for command in commands:
            with self.subTest(command=type(command).__name__):
                self.assertTrue(self.handler.supports(command))

    def test_does_not_support_query_commands(self):
        for command in (
            sql.CommandStatementQuery(query="SELECT 1"),
            sql.TicketStatementQuery(statement_handle=b"test-ticket"),
        ):
            with self.subTest(command=type(command).__name__):
                self.assertFalse(self.handler.supports(command))

    def test_get_schema_for_all_commands(self):
        commands = (
            (sql.CommandGetCatalogs(), FLIGHT_CATALOGS_SCHEMA),
            (sql.CommandGetDbSchemas(), FLIGHT_DB_SCHEMAS_SCHEMA),
            (sql.CommandGetTables(), FLIGHT_TABLES_SCHEMA),
            (sql.CommandGetTables(include_schema=False), FLIGHT_TABLES_SCHEMA),
            (sql.CommandGetTables(include_schema=True), FLIGHT_TABLES_WITH_SCHEMA),
            (sql.CommandGetTableTypes(), FLIGHT_TABLE_TYPES_SCHEMA),
            *self.key_commands(),
        )

        for command, schema in commands:
            with self.subTest(command=command):
                self.assertTrue(
                    self.handler.get_schema(command).equals(
                        schema, check_metadata=True
                    )
                )

        # Advertised response schemas must not require DB calls.
        self.assertEqual(self.service.mock_calls, [])

    def test_unsupported_command(self):
        command = sql.CommandStatementQuery(query="SELECT 1")

        with self.assertRaisesRegex(NotImplementedError, "CommandStatementQuery"):
            self.handler.get_schema(command)

        with self.assertRaisesRegex(NotImplementedError, "CommandStatementQuery"):
            self.handler.execute(command)

        self.assertEqual(self.service.mock_calls, [])

    def test_optional_field_preserves_presence(self):
        for command, expected in (
            (sql.CommandGetTables(), None),
            (sql.CommandGetTables(catalog=""), ""),
            (sql.CommandGetTables(catalog="astronomy"), "astronomy"),
        ):
            with self.subTest(command=command):
                self.assertEqual(
                    self.handler.optional_field(command, "catalog"),
                    expected,
                )

    # --------------------------------------------------
    # Catalog discovery
    # --------------------------------------------------

    def test_get_catalogs(self):
        self.service.list_catalogs.return_value = [
            CatalogMetadata(uuid.uuid4(), "astronomy", "Astronomical data"),
            CatalogMetadata(uuid.uuid4(), "research", None),
        ]

        result = self.handler.execute(sql.CommandGetCatalogs())

        self.assert_response(
            result,
            FLIGHT_CATALOGS_SCHEMA,
            [
                {"catalog_name": "astronomy"},
                {"catalog_name": "research"},
            ],
        )
        self.service.list_catalogs.assert_called_once_with()
        self.assertEqual(len(self.service.mock_calls), 1)

    def test_get_empty_catalogs(self):
        self.service.list_catalogs.return_value = []

        result = self.handler.execute(sql.CommandGetCatalogs())

        self.assert_response(result, FLIGHT_CATALOGS_SCHEMA, [])
        self.service.list_catalogs.assert_called_once_with()

    # --------------------------------------------------
    # Database schema discovery
    # --------------------------------------------------

    def test_get_db_schemas(self):
        self.service.discover_schemas.return_value = [
            SchemaDiscoveryMetadata("astronomy", "galaxies"),
            SchemaDiscoveryMetadata("research", "stars"),
        ]

        result = self.handler.execute(sql.CommandGetDbSchemas())

        self.assert_response(
            result,
            FLIGHT_DB_SCHEMAS_SCHEMA,
            [
                {
                    "catalog_name": "astronomy",
                    "db_schema_name": "galaxies",
                },
                {
                    "catalog_name": "research",
                    "db_schema_name": "stars",
                },
            ],
        )
        self.service.discover_schemas.assert_called_once_with(
            catalog=None, schema_pattern=None
        )
        self.assertEqual(len(self.service.mock_calls), 1)

    def test_get_db_schemas_forwards_filters(self):
        self.service.discover_schemas.return_value = [
            SchemaDiscoveryMetadata("astronomy", "galaxies"),
        ]
        command = sql.CommandGetDbSchemas(
            catalog="astronomy", db_schema_filter_pattern="gal%"
        )

        result = self.handler.execute(command)

        self.assert_response(
            result,
            FLIGHT_DB_SCHEMAS_SCHEMA,
            [{"catalog_name": "astronomy", "db_schema_name": "galaxies"}],
        )
        self.service.discover_schemas.assert_called_once_with(
            catalog="astronomy", schema_pattern="gal%"
        )

    def test_get_db_schemas_with_explicit_empty_filters(self):
        self.service.discover_schemas.return_value = []
        command = sql.CommandGetDbSchemas(
            catalog="", db_schema_filter_pattern=""
        )

        result = self.handler.execute(command)

        self.assert_response(result, FLIGHT_DB_SCHEMAS_SCHEMA, [])
        self.service.discover_schemas.assert_called_once_with(
            catalog="", schema_pattern=""
        )

    # --------------------------------------------------
    # Table discovery
    # --------------------------------------------------

    def test_get_tables_without_column_schemas(self):
        # No Arrow schema is needed when include_schema is false.
        self.service.discover_tables.return_value = [
            TableDiscoveryMetadata("astronomy", "galaxies", "m31", "TABLE"),
            TableDiscoveryMetadata("astronomy", "galaxies", "m32", "TABLE"),
        ]

        result = self.handler.execute(sql.CommandGetTables())

        self.assert_response(
            result,
            FLIGHT_TABLES_SCHEMA,
            [
                {
                    "catalog_name": "astronomy",
                    "db_schema_name": "galaxies",
                    "table_name": "m31",
                    "table_type": "TABLE",
                },
                {
                    "catalog_name": "astronomy",
                    "db_schema_name": "galaxies",
                    "table_name": "m32",
                    "table_type": "TABLE",
                },
            ],
        )
        self.service.discover_tables.assert_called_once_with(
            catalog=None,
            schema_pattern=None,
            table_pattern=None,
            table_types=[],
        )
        self.assertEqual(len(self.service.mock_calls), 1)

    def test_get_tables_with_column_schemas(self):
        second_schema = pa.schema([pa.field("name", pa.string())])
        self.service.discover_tables.return_value = [
            self.table,
            TableDiscoveryMetadata(
                "astronomy", "galaxies", "m32", "TABLE", second_schema
            ),
        ]

        result = self.handler.execute(sql.CommandGetTables(include_schema=True))

        self.assertTrue(
            result.schema.equals(FLIGHT_TABLES_WITH_SCHEMA, check_metadata=True)
        )
        self.assertEqual(result.num_rows, 2)

        for result_row, table_name, schema in zip(
            result.to_pylist(), ("m31", "m32"), (self.arrow_schema, second_schema)
        ):
            with self.subTest(table=table_name):
                self.assertEqual(result_row["catalog_name"], "astronomy")
                self.assertEqual(result_row["db_schema_name"], "galaxies")
                self.assertEqual(result_row["table_name"], table_name)
                self.assertEqual(result_row["table_type"], "TABLE")
                self.assertIsInstance(result_row["table_schema"], bytes)

                decoded_schema = pa.ipc.read_schema(
                    pa.BufferReader(result_row["table_schema"])
                )
                self.assertTrue(decoded_schema.equals(schema, check_metadata=True))

        # In the submitted implementation the metadata service always
        # retrieves arrow_schema; include_schema only changes the response.
        self.service.discover_tables.assert_called_once_with(
            catalog=None,
            schema_pattern=None,
            table_pattern=None,
            table_types=[],
        )

    def test_get_tables_forwards_all_filters(self):
        self.service.discover_tables.return_value = [self.table]
        command = sql.CommandGetTables(
            catalog="astronomy",
            db_schema_filter_pattern="gal%",
            table_name_filter_pattern="m__",
            table_types=["TABLE", "VIEW"],
            include_schema=True,
        )

        result = self.handler.execute(command)

        self.assertEqual(result.num_rows, 1)
        self.assertTrue(result.schema.equals(FLIGHT_TABLES_WITH_SCHEMA))
        self.service.discover_tables.assert_called_once_with(
            catalog="astronomy",
            schema_pattern="gal%",
            table_pattern="m__",
            table_types=["TABLE", "VIEW"],
        )

    def test_get_tables_with_explicit_empty_filters(self):
        self.service.discover_tables.return_value = []
        command = sql.CommandGetTables(
            catalog="",
            db_schema_filter_pattern="",
            table_name_filter_pattern="",
        )

        result = self.handler.execute(command)

        self.assert_response(result, FLIGHT_TABLES_SCHEMA, [])
        self.service.discover_tables.assert_called_once_with(
            catalog="", schema_pattern="", table_pattern="", table_types=[]
        )

    def test_get_tables_empty_results_with_and_without_schema(self):
        for include_schema, schema in (
            (False, FLIGHT_TABLES_SCHEMA),
            (True, FLIGHT_TABLES_WITH_SCHEMA),
        ):
            with self.subTest(include_schema=include_schema):
                self.service.reset_mock()
                self.service.discover_tables.return_value = []
                command = sql.CommandGetTables(
                    table_types=["VIEW"],
                    include_schema=include_schema,
                )

                result = self.handler.execute(command)

                self.assert_response(result, schema, [])
                self.service.discover_tables.assert_called_once_with(
                    catalog=None,
                    schema_pattern=None,
                    table_pattern=None,
                    table_types=["VIEW"],
                )

    # --------------------------------------------------
    # Static metadata responses
    # --------------------------------------------------

    def test_get_table_types(self):
        result = self.handler.execute(sql.CommandGetTableTypes())

        self.assert_response(
            result, FLIGHT_TABLE_TYPES_SCHEMA, [{"table_type": "TABLE"}]
        )
        self.assertEqual(self.service.mock_calls, [])

    def test_key_commands_return_typed_empty_tables(self):
        for command, schema in self.key_commands():
            with self.subTest(command=type(command).__name__):
                self.assert_response(self.handler.execute(command), schema, [])

        self.assertEqual(self.service.mock_calls, [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
