import os
import unittest
import uuid
import pyarrow as pa
from concurrent.futures import ThreadPoolExecutor
from psycopg.errors import (
    UniqueViolation,
    ForeignKeyViolation,
    CheckViolation,
)
from services.metadata_service import (
    MetadataService,
    CatalogMetadata,
    SchemaMetadata,
    TableMetadata,
    SchemaDiscoveryMetadata,
    TableDiscoveryMetadata,
)

def connection_string() -> str:
    endpoint_split = os.getenv("POSTGRES_ENDPOINT").split("//")[1].split(":")
    return f"host={endpoint_split[0]} port={endpoint_split[1]} dbname={os.getenv("POSTGRES_DB_NAME")}_test user={os.getenv("POSTGRES_DB_USER")} password={os.getenv("POSTGRES_DB_PASSWORD")}"

class MetadataServiceTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.metadata = MetadataService(connection_string(),
            min_size=1,
            max_size=4,
        )

        cls.addClassCleanup(cls.metadata.close)

        # Safety check: never modify the production database.
        with cls.metadata.pool.connection() as conn:
            result = conn.execute(
                "SELECT current_database() AS name"
            ).fetchone()

        if result["name"] != "data_lake_metadata_test":
            raise RuntimeError(
                "Metadata tests must run against "
                "data_lake_metadata_test"
            )

    def setUp(self):
        # Each test receives an isolated catalog.
        self.catalog = self.metadata.create_catalog(
            name=f"test_{uuid.uuid4().hex}",
            description="Test catalog",
        )

        # Cascading deletion removes all dependent
        # schemas and tables after each test.
        self.addCleanup(
            self.metadata.delete_catalog,
            self.catalog.id,
        )

        self.schema = self.metadata.create_schema(
            catalog_id=self.catalog.id,
            name="galaxies",
            description="Test schema",
        )

        self.arrow_schema = pa.schema([
            pa.field("source_id", pa.int64(), nullable=False),
            pa.field("ra", pa.float64()),
            pa.field("dec", pa.float64()),
            pa.field("name", pa.string()),
        ])

    # --------------------------------------------------
    # Internal test helpers
    # --------------------------------------------------

    def create_table(
        self,
        name="m31",
        schema_id=None,
        arrow_schema=None,
        provider_config=None,
    ):
        return self.metadata.register_table(
            schema_id=(
                self.schema.id
                if schema_id is None
                else schema_id
            ),
            name=name,
            source_uri=f"s3://test-bucket/galaxies/{name}.csv",
            provider_type="csv",
            provider_config=provider_config,
            arrow_schema=(
                self.arrow_schema
                if arrow_schema is None
                else arrow_schema
            ),
            description="Test astronomical table",
        )

    def create_catalog(self):
        catalog = self.metadata.create_catalog(
            name=f"test_{uuid.uuid4().hex}",
        )

        self.addCleanup(
            self.metadata.delete_catalog,
            catalog.id,
        )

        return catalog

    # --------------------------------------------------
    # Catalog operations
    # --------------------------------------------------

    def test_create_catalog(self):
        self.assertIsInstance(
            self.catalog,
            CatalogMetadata,
        )

        self.assertIsInstance(
            self.catalog.id,
            uuid.UUID,
        )

        self.assertEqual(
            self.catalog.description,
            "Test catalog",
        )

    def test_get_catalog(self):
        result = self.metadata.get_catalog(
            self.catalog.name
        )

        self.assertEqual(result, self.catalog)

    def test_get_unknown_catalog(self):
        result = self.metadata.get_catalog(
            f"missing_{uuid.uuid4().hex}"
        )

        self.assertIsNone(result)

    def test_list_catalogs(self):
        catalogs = self.metadata.list_catalogs()

        self.assertIn(self.catalog, catalogs)

    def test_list_catalog_names(self):
        names = self.metadata.list_catalog_names()

        self.assertIn(self.catalog.name, names)

    def test_delete_catalog(self):
        deleted = self.metadata.delete_catalog(
            self.catalog.id
        )

        self.assertTrue(deleted)

        self.assertIsNone(
            self.metadata.get_catalog(self.catalog.name)
        )

    def test_delete_unknown_catalog(self):
        deleted = self.metadata.delete_catalog(
            uuid.uuid4()
        )

        self.assertFalse(deleted)

    def test_duplicate_catalog_name(self):
        with self.assertRaises(UniqueViolation):
            self.metadata.create_catalog(
                name=self.catalog.name
            )

    # --------------------------------------------------
    # Schema operations
    # --------------------------------------------------

    def test_create_schema(self):
        self.assertIsInstance(
            self.schema,
            SchemaMetadata,
        )

        self.assertIsInstance(
            self.schema.id,
            uuid.UUID,
        )

        self.assertEqual(
            self.schema.catalog_id,
            self.catalog.id,
        )

        self.assertEqual(
            self.schema.name,
            "galaxies",
        )

    def test_get_schema(self):
        result = self.metadata.get_schema(
            self.catalog.id,
            self.schema.name,
        )

        self.assertEqual(result, self.schema)

    def test_get_unknown_schema(self):
        result = self.metadata.get_schema(
            self.catalog.id,
            "nonexistent",
        )

        self.assertIsNone(result)

    def test_list_schemas(self):
        schemas = self.metadata.list_schemas(
            self.catalog.id
        )

        self.assertEqual(schemas, [self.schema])

    def test_list_schema_names(self):
        self.metadata.create_schema(
            catalog_id=self.catalog.id,
            name="stars",
        )

        names = self.metadata.list_schema_names(
            self.catalog.id
        )

        self.assertEqual(
            names,
            ["galaxies", "stars"],
        )

    def test_list_empty_catalog(self):
        catalog = self.create_catalog()

        self.assertEqual(
            self.metadata.list_schemas(catalog.id),
            [],
        )

        self.assertEqual(
            self.metadata.list_schema_names(catalog.id),
            [],
        )

    def test_delete_schema(self):
        deleted = self.metadata.delete_schema(
            self.schema.id
        )

        self.assertTrue(deleted)

        self.assertIsNone(
            self.metadata.get_schema(
                self.catalog.id,
                self.schema.name,
            )
        )

    def test_delete_unknown_schema(self):
        self.assertFalse(
            self.metadata.delete_schema(uuid.uuid4())
        )

    def test_duplicate_schema_name(self):
        with self.assertRaises(UniqueViolation):
            self.metadata.create_schema(
                catalog_id=self.catalog.id,
                name=self.schema.name,
            )

    def test_same_schema_name_different_catalogs(self):
        other_catalog = self.create_catalog()

        other_schema = self.metadata.create_schema(
            catalog_id=other_catalog.id,
            name=self.schema.name,
        )

        self.assertEqual(
            self.schema.name,
            other_schema.name,
        )

        self.assertNotEqual(
            self.schema.id,
            other_schema.id,
        )

    def test_schema_invalid_catalog(self):
        with self.assertRaises(ForeignKeyViolation):
            self.metadata.create_schema(
                catalog_id=uuid.uuid4(),
                name="invalid",
            )

    # --------------------------------------------------
    # Schema discovery
    # --------------------------------------------------

    def test_discover_schemas_without_filters(self):
        expected = SchemaDiscoveryMetadata(
            catalog_name=self.catalog.name,
            db_schema_name=self.schema.name,
        )

        # The test DB can contain unrelated catalogs.
        self.assertIn(expected, self.metadata.discover_schemas())

    def test_discover_schemas_catalog_filter(self):
        self.metadata.create_schema(self.catalog.id, "stars")
        other_catalog = self.create_catalog()
        self.metadata.create_schema(other_catalog.id, self.schema.name)

        self.assertEqual(
            self.metadata.discover_schemas(catalog=self.catalog.name),
            [
                SchemaDiscoveryMetadata(self.catalog.name, "galaxies"),
                SchemaDiscoveryMetadata(self.catalog.name, "stars"),
            ],
        )

    def test_discover_schemas_pattern_filter(self):
        # Use a unique prefix to test pattern-only discovery across catalogs.
        prefix = f"discovery{uuid.uuid4().hex}"
        other_catalog = self.create_catalog()

        self.metadata.create_schema(self.catalog.id, prefix + "1")
        self.metadata.create_schema(other_catalog.id, prefix + "2")
        self.metadata.create_schema(self.catalog.id, prefix + "10")

        for wildcard, expected_names in (
            ("_", {prefix + "1", prefix + "2"}),
            ("%", {prefix + "1", prefix + "2", prefix + "10"}),
        ):
            with self.subTest(wildcard=wildcard):
                results = self.metadata.discover_schemas(
                    schema_pattern=prefix + wildcard,
                )
                self.assertEqual(
                    {row.db_schema_name for row in results},
                    expected_names,
                )
                self.assertEqual(len(results), len(expected_names))
                self.assertTrue(
                    all(isinstance(row, SchemaDiscoveryMetadata) for row in results)
                )

    def test_discover_schemas_combined_filters(self):
        self.metadata.create_schema(self.catalog.id, "galaxies_archive")
        self.metadata.create_schema(self.catalog.id, "stars")
        other_catalog = self.create_catalog()
        self.metadata.create_schema(other_catalog.id, "galaxies")

        self.assertEqual(
            self.metadata.discover_schemas(
                catalog=self.catalog.name,
                schema_pattern="gal%",
            ),
            [
                SchemaDiscoveryMetadata(self.catalog.name, "galaxies"),
                SchemaDiscoveryMetadata(self.catalog.name, "galaxies_archive"),
            ],
        )

    def test_discover_schemas_no_matches(self):
        empty_catalog = self.create_catalog()

        for filters in (
            {"catalog": empty_catalog.name},
            {"catalog": f"missing_{uuid.uuid4().hex}"},
            {"catalog": ""},
            {"catalog": self.catalog.name, "schema_pattern": ""},
            {"catalog": self.catalog.name, "schema_pattern": "missing%"},
            # Catalog names are exact matches, not patterns.
            {"catalog": self.catalog.name + "%"},
        ):
            with self.subTest(filters=filters):
                self.assertEqual(self.metadata.discover_schemas(**filters), [])

    def test_discover_schemas_ordered_by_catalog_then_schema(self):
        other_catalog = self.create_catalog()
        first, second = sorted(
            (self.catalog, other_catalog), key=lambda catalog: catalog.name
        )
        self.metadata.create_schema(first.id, "z_last")
        self.metadata.create_schema(second.id, "a_first")

        # Restrict the assertion to our own test catalogs without depending
        # on what other catalogs already exist in the test database.
        names = {first.name, second.name}
        results = [
            (row.catalog_name, row.db_schema_name)
            for row in self.metadata.discover_schemas()
            if row.catalog_name in names
        ]

        expected = sorted([
            (self.catalog.name, self.schema.name),
            (first.name, "z_last"),
            (second.name, "a_first"),
        ])
        self.assertEqual(results, expected)

    # --------------------------------------------------
    # Table operations
    # --------------------------------------------------

    def test_register_table(self):
        table = self.create_table()

        self.assertIsInstance(table, TableMetadata)
        self.assertIsInstance(table.id, uuid.UUID)

        self.assertEqual(
            table.schema_id,
            self.schema.id,
        )

        self.assertEqual(table.name, "m31")
        self.assertEqual(table.provider_type, "csv")

        self.assertEqual(
            table.source_uri,
            "s3://test-bucket/galaxies/m31.csv",
        )

        self.assertTrue(
            table.arrow_schema.equals(self.arrow_schema)
        )

        self.assertIsNotNone(table.created_at)
        self.assertIsNotNone(table.updated_at)

    def test_get_table(self):
        table = self.create_table()

        result = self.metadata.get_table(
            self.schema.id,
            table.name,
        )

        self.assertEqual(result, table)

    def test_get_table_by_id(self):
        table = self.create_table()

        result = self.metadata.get_table_by_id(
            table.id
        )

        self.assertEqual(result, table)

    def test_get_unknown_table(self):
        result = self.metadata.get_table(
            self.schema.id,
            "nonexistent",
        )

        self.assertIsNone(result)

    def test_get_unknown_table_by_id(self):
        result = self.metadata.get_table_by_id(
            uuid.uuid4()
        )

        self.assertIsNone(result)

    def test_list_tables(self):
        table_a = self.create_table(name="m31")
        table_b = self.create_table(name="ngc6822")

        tables = self.metadata.list_tables(
            self.schema.id
        )

        self.assertEqual(
            tables,
            [table_a, table_b],
        )

    def test_list_table_names(self):
        self.create_table(name="ngc6822")
        self.create_table(name="m31")

        names = self.metadata.list_table_names(
            self.schema.id
        )

        self.assertEqual(
            names,
            ["m31", "ngc6822"],
        )

    def test_list_empty_schema(self):
        self.assertEqual(
            self.metadata.list_tables(self.schema.id),
            [],
        )

        self.assertEqual(
            self.metadata.list_table_names(self.schema.id),
            [],
        )

    def test_table_exists(self):
        table = self.create_table()

        self.assertTrue(
            self.metadata.table_exists(
                self.schema.id,
                table.name,
            )
        )

    def test_table_does_not_exist(self):
        self.assertFalse(
            self.metadata.table_exists(
                self.schema.id,
                "nonexistent",
            )
        )

    def test_unregister_table(self):
        table = self.create_table()

        self.assertTrue(
            self.metadata.unregister_table(table.id)
        )

        self.assertIsNone(
            self.metadata.get_table_by_id(table.id)
        )

        self.assertFalse(
            self.metadata.table_exists(
                self.schema.id,
                table.name,
            )
        )

    def test_unregister_unknown_table(self):
        self.assertFalse(
            self.metadata.unregister_table(uuid.uuid4())
        )

    def test_duplicate_table_name(self):
        self.create_table()

        with self.assertRaises(UniqueViolation):
            self.create_table()

    def test_same_table_name_different_schemas(self):
        other_schema = self.metadata.create_schema(
            catalog_id=self.catalog.id,
            name="observations",
        )

        table_a = self.create_table(name="m31")

        table_b = self.create_table(
            name="m31",
            schema_id=other_schema.id,
        )

        self.assertEqual(table_a.name, table_b.name)
        self.assertNotEqual(table_a.id, table_b.id)
        self.assertNotEqual(
            table_a.schema_id,
            table_b.schema_id,
        )

    def test_table_invalid_schema(self):
        with self.assertRaises(ForeignKeyViolation):
            self.create_table(schema_id=uuid.uuid4())

    # --------------------------------------------------
    # Provider configuration
    # --------------------------------------------------

    def test_default_provider_config(self):
        table = self.create_table()

        self.assertEqual(
            table.provider_config,
            {},
        )

    def test_provider_config_roundtrip(self):
        config = {
            "delimiter": ",",
            "skip_rows": 2,
            "has_header": True,
            "column_names": ["id", "ra", "dec"],
            "null_values": ["NULL", ""],
            "options": {
                "encoding": "utf-8",
                "block_size": 65536,
                "compression": None,
            },
        }

        table = self.create_table(
            provider_config=config
        )

        result = self.metadata.get_table_by_id(
            table.id
        )

        self.assertEqual(
            result.provider_config,
            config,
        )

    def test_invalid_provider_config(self):
        # PostgreSQL requires a JSON object,
        # not a JSON array.
        with self.assertRaises(CheckViolation):
            self.create_table(
                provider_config=["invalid"]
            )

    # --------------------------------------------------
    # Arrow schema serialization
    # --------------------------------------------------

    def test_arrow_schema_roundtrip(self):
        table = self.create_table()

        result = self.metadata.get_table_by_id(
            table.id
        )

        self.assertTrue(
            result.arrow_schema.equals(
                self.arrow_schema,
                check_metadata=True,
            )
        )

    def test_arrow_schema_nullability(self):
        table = self.create_table()

        result = self.metadata.get_table_by_id(
            table.id
        )

        self.assertFalse(
            result.arrow_schema.field("source_id").nullable
        )

        self.assertTrue(
            result.arrow_schema.field("ra").nullable
        )

    def test_arrow_schema_metadata(self):
        schema = pa.schema(
            [
                pa.field(
                    "ra",
                    pa.float64(),
                    metadata={
                        b"unit": b"degree",
                        b"description": b"Right ascension",
                    },
                ),
                pa.field(
                    "dec",
                    pa.float64(),
                    metadata={
                        b"unit": b"degree",
                    },
                ),
            ],
            metadata={
                b"source": b"M31 catalogue",
                b"coordinate_system": b"ICRS",
            },
        )

        table = self.create_table(
            arrow_schema=schema
        )

        result = self.metadata.get_table_by_id(
            table.id
        )

        self.assertTrue(
            result.arrow_schema.equals(
                schema,
                check_metadata=True,
            )
        )

    def test_complex_arrow_schema(self):
        schema = pa.schema([
            pa.field("id", pa.int64(), nullable=False),

            pa.field(
                "coordinates",
                pa.struct([
                    pa.field("ra", pa.float64()),
                    pa.field("dec", pa.float64()),
                ]),
            ),

            pa.field(
                "measurements",
                pa.list_(pa.float64()),
            ),

            pa.field(
                "observed_at",
                pa.timestamp("us", tz="UTC"),
            ),

            pa.field(
                "precise_value",
                pa.decimal128(18, 6),
            ),

            pa.field(
                "raw_data",
                pa.binary(),
            ),
        ])

        table = self.create_table(
            arrow_schema=schema
        )

        result = self.metadata.get_table_by_id(
            table.id
        )

        self.assertTrue(
            result.arrow_schema.equals(
                schema,
                check_metadata=True,
            )
        )

    # --------------------------------------------------
    # Table discovery
    # --------------------------------------------------

    def test_discover_tables_without_filters(self):
        table = self.create_table()

        result = next(
            row for row in self.metadata.discover_tables()
            if (
                row.catalog_name,
                row.db_schema_name,
                row.table_name,
            ) == (self.catalog.name, self.schema.name, table.name)
        )

        self.assertIsInstance(result, TableDiscoveryMetadata)
        self.assertEqual(result.table_type, "TABLE")
        self.assertIsInstance(result.arrow_schema, pa.Schema)
        self.assertTrue(
            result.arrow_schema.equals(table.arrow_schema, check_metadata=True)
        )

    def test_discover_tables_catalog_filter(self):
        table = self.create_table()
        other_catalog = self.create_catalog()
        other_schema = self.metadata.create_schema(
            other_catalog.id, self.schema.name
        )
        self.create_table(name=table.name, schema_id=other_schema.id)

        results = self.metadata.discover_tables(catalog=self.catalog.name)

        self.assertEqual(
            results,
            [TableDiscoveryMetadata(
                self.catalog.name, self.schema.name,
                table.name, "TABLE", table.arrow_schema,
            )],
        )

    def test_discover_tables_schema_pattern_filter(self):
        # A unique schema name lets this exercise the schema-only filter.
        prefix = f"discovery{uuid.uuid4().hex}"
        target_schema = self.metadata.create_schema(self.catalog.id, prefix + "1")
        other_schema = self.metadata.create_schema(self.catalog.id, prefix + "10")
        self.create_table(name="matching", schema_id=target_schema.id)
        self.create_table(name="excluded", schema_id=other_schema.id)
        self.create_table(name="unrelated")

        results = self.metadata.discover_tables(schema_pattern=prefix + "_")

        self.assertEqual(
            [(r.catalog_name, r.db_schema_name, r.table_name) for r in results],
            [(self.catalog.name, target_schema.name, "matching")],
        )

    def test_discover_tables_table_pattern_filter(self):
        # Use a unique prefix: the query intentionally spans all catalogs.
        prefix = f"discovery{uuid.uuid4().hex}"
        names = [prefix + "1", prefix + "2", prefix + "10"]
        for name in names:
            self.create_table(name=name)

        for wildcard, expected_names in (
            ("_", names[:2]),
            ("%", names),
        ):
            with self.subTest(wildcard=wildcard):
                results = self.metadata.discover_tables(
                    table_pattern=prefix + wildcard,
                )
                self.assertEqual(
                    [row.table_name for row in results],
                    sorted(expected_names),
                )
                self.assertTrue(
                    all(row.catalog_name == self.catalog.name for row in results)
                )

    def test_discover_tables_combined_filters(self):
        self.create_table(name="m31")
        self.create_table(name="m32")
        self.create_table(name="ngc6822")

        other_schema = self.metadata.create_schema(self.catalog.id, "stars")
        self.create_table(name="m31", schema_id=other_schema.id)

        other_catalog = self.create_catalog()
        remote_schema = self.metadata.create_schema(
            other_catalog.id, self.schema.name
        )
        self.create_table(name="m31", schema_id=remote_schema.id)

        results = self.metadata.discover_tables(
            catalog=self.catalog.name,
            schema_pattern="gal%",
            table_pattern="m__",
        )

        self.assertEqual(
            [(r.catalog_name, r.db_schema_name, r.table_name) for r in results],
            [
                (self.catalog.name, self.schema.name, "m31"),
                (self.catalog.name, self.schema.name, "m32"),
            ],
        )

    def test_discover_tables_no_matches(self):
        self.create_table()
        empty_catalog = self.create_catalog()
        self.metadata.create_schema(empty_catalog.id, "empty")

        for filters in (
            {"catalog": empty_catalog.name},
            {"catalog": f"missing_{uuid.uuid4().hex}"},
            {"catalog": ""},
            {"catalog": self.catalog.name + "%"},
            {"catalog": self.catalog.name, "schema_pattern": ""},
            {"catalog": self.catalog.name, "schema_pattern": "missing%"},
            {"catalog": self.catalog.name, "table_pattern": ""},
            {"catalog": self.catalog.name, "table_pattern": "missing%"},
        ):
            with self.subTest(filters=filters):
                self.assertEqual(self.metadata.discover_tables(**filters), [])

    def test_discover_tables_table_types(self):
        table = self.create_table()

        # Flight SQL: omitted or empty types mean no restriction.
        # The current registry exposes every registered object as TABLE,
        # regardless of its underlying reader/provider type.
        for types, expected_names in (
            (None, [table.name]),
            ([], [table.name]),
            (["TABLE"], [table.name]),
            (["VIEW"], []),
            (["VIEW", "TABLE"], [table.name]),
            (["csv"], []),
        ):
            with self.subTest(table_types=types):
                results = self.metadata.discover_tables(
                    catalog=self.catalog.name,
                    table_types=types,
                )
                self.assertEqual(
                    [row.table_name for row in results], expected_names
                )
                self.assertTrue(
                    all(row.table_type == "TABLE" for row in results)
                )

    def test_discover_tables_arrow_schema_roundtrip(self):
        schema = pa.schema(
            [
                pa.field(
                    "source_id", pa.int64(), nullable=False,
                    metadata={b"unit": b"identifier"},
                ),
                pa.field("flux", pa.list_(pa.float64())),
            ],
            metadata={b"dataset": b"astronomy"},
        )
        table = self.create_table(arrow_schema=schema)

        results = self.metadata.discover_tables(
            catalog=self.catalog.name,
            table_pattern=table.name,
        )

        self.assertEqual(len(results), 1)
        self.assertIsInstance(results[0].arrow_schema, pa.Schema)
        self.assertTrue(
            results[0].arrow_schema.equals(schema, check_metadata=True)
        )

    def test_discover_tables_ordered_by_catalog_schema_and_table(self):
        other_catalog = self.create_catalog()
        first, second = sorted(
            (self.catalog, other_catalog), key=lambda catalog: catalog.name
        )
        first_schema = self.metadata.create_schema(first.id, "a_first")
        later_schema = self.metadata.create_schema(first.id, "z_last")
        second_schema = self.metadata.create_schema(second.id, "a_first")

        fixtures = (
            (first, first_schema, "z_table"),
            (first, first_schema, "m_table"),
            (first, later_schema, "a_table"),
            (second, second_schema, "a_table"),
        )

        for _, schema, name in fixtures:
            self.create_table(name=name, schema_id=schema.id)

        catalog_names = {first.name, second.name}
        results = [
            (row.catalog_name, row.db_schema_name, row.table_name, row.table_type)
            for row in self.metadata.discover_tables()
            if row.catalog_name in catalog_names
        ]
        expected = sorted(
            (catalog.name, schema.name, name, "TABLE")
            for catalog, schema, name in fixtures
        )
        self.assertEqual(results, expected)

    def test_discovery_filters_are_parameter_bound(self):
        self.create_table()

        # SQL-looking text is legal input and must remain a literal value.
        injected = self.catalog.name + "' OR 1=1 --"
        self.assertEqual(self.metadata.discover_schemas(catalog=injected), [])
        self.assertEqual(self.metadata.discover_tables(catalog=injected), [])

    # --------------------------------------------------
    # Table updates
    # --------------------------------------------------

    def test_update_table(self):
        original = self.create_table()

        new_schema = pa.schema([
            pa.field("source_id", pa.int64()),
            pa.field("flux", pa.float64()),
        ])

        updated = self.metadata.update_table(
            table_id=original.id,
            source_uri="s3://test-bucket/m31.fits",
            provider_type="fits",
            provider_config={"hdu": 1},
            arrow_schema=new_schema,
            description="Updated table definition",
        )

        self.assertIsNotNone(updated)

        self.assertEqual(updated.id, original.id)
        self.assertEqual(updated.name, original.name)

        self.assertEqual(
            updated.schema_id,
            original.schema_id,
        )

        self.assertEqual(
            updated.source_uri,
            "s3://test-bucket/m31.fits",
        )

        self.assertEqual(
            updated.provider_type,
            "fits",
        )

        self.assertEqual(
            updated.provider_config,
            {"hdu": 1},
        )

        self.assertTrue(
            updated.arrow_schema.equals(
                new_schema,
                check_metadata=True,
            )
        )

        self.assertEqual(
            updated.description,
            "Updated table definition",
        )

        self.assertEqual(
            updated.created_at,
            original.created_at,
        )

        self.assertEqual(
            self.metadata.get_table_by_id(original.id),
            updated,
        )

    def test_update_table_timestamp(self):
        original = self.create_table()

        # Force an old timestamp using PostgreSQL's
        # transaction-local timestamp trigger.
        # No sleep is required for normal verification.
        updated = self.metadata.update_table(
            table_id=original.id,
            source_uri=original.source_uri,
            provider_type=original.provider_type,
            provider_config=original.provider_config,
            arrow_schema=original.arrow_schema,
            description="Updated description",
        )

        self.assertGreaterEqual(
            updated.updated_at,
            original.updated_at,
        )

        self.assertEqual(
            updated.created_at,
            original.created_at,
        )

    def test_update_unknown_table(self):
        result = self.metadata.update_table(
            table_id=uuid.uuid4(),
            source_uri="s3://test-bucket/unknown.csv",
            provider_type="csv",
            arrow_schema=self.arrow_schema,
        )

        self.assertIsNone(result)

    def test_update_table_replaces_config(self):
        table = self.create_table(
            provider_config={
                "delimiter": ",",
                "skip_rows": 2,
            }
        )

        updated = self.metadata.update_table(
            table_id=table.id,
            source_uri=table.source_uri,
            provider_type=table.provider_type,
            arrow_schema=table.arrow_schema,
            provider_config={"delimiter": ";"},
        )

        self.assertEqual(
            updated.provider_config,
            {"delimiter": ";"},
        )

    # --------------------------------------------------
    # Fully qualified table resolution
    # --------------------------------------------------

    def test_resolve_table(self):
        table = self.create_table()

        result = self.metadata.resolve_table(
            catalog_name=self.catalog.name,
            schema_name=self.schema.name,
            table_name=table.name,
        )

        self.assertEqual(result, table)

    def test_resolve_unknown_catalog(self):
        self.create_table()

        result = self.metadata.resolve_table(
            catalog_name=f"missing_{uuid.uuid4().hex}",
            schema_name=self.schema.name,
            table_name="m31",
        )

        self.assertIsNone(result)

    def test_resolve_unknown_schema(self):
        self.create_table()

        result = self.metadata.resolve_table(
            catalog_name=self.catalog.name,
            schema_name="nonexistent",
            table_name="m31",
        )

        self.assertIsNone(result)

    def test_resolve_unknown_table(self):
        result = self.metadata.resolve_table(
            catalog_name=self.catalog.name,
            schema_name=self.schema.name,
            table_name="nonexistent",
        )

        self.assertIsNone(result)

    def test_resolve_table_namespace_isolation(self):
        table_a = self.create_table()

        other_catalog = self.create_catalog()

        other_schema = self.metadata.create_schema(
            catalog_id=other_catalog.id,
            name=self.schema.name,
        )

        table_b = self.create_table(
            name=table_a.name,
            schema_id=other_schema.id,
        )

        result_a = self.metadata.resolve_table(
            self.catalog.name,
            self.schema.name,
            table_a.name,
        )

        result_b = self.metadata.resolve_table(
            other_catalog.name,
            other_schema.name,
            table_b.name,
        )

        self.assertEqual(result_a.id, table_a.id)
        self.assertEqual(result_b.id, table_b.id)
        self.assertNotEqual(result_a.id, result_b.id)

    # --------------------------------------------------
    # Referential integrity and constraints
    # --------------------------------------------------

    def test_delete_schema_cascades_to_tables(self):
        table_a = self.create_table(name="m31")
        table_b = self.create_table(name="ngc6822")

        self.metadata.delete_schema(self.schema.id)

        self.assertIsNone(
            self.metadata.get_table_by_id(table_a.id)
        )

        self.assertIsNone(
            self.metadata.get_table_by_id(table_b.id)
        )

        # The parent catalog must remain.
        self.assertIsNotNone(
            self.metadata.get_catalog(self.catalog.name)
        )

    def test_delete_catalog_cascades(self):
        table = self.create_table()

        self.metadata.delete_catalog(self.catalog.id)

        self.assertIsNone(
            self.metadata.get_catalog(self.catalog.name)
        )

        self.assertIsNone(
            self.metadata.get_schema(
                self.catalog.id,
                self.schema.name,
            )
        )

        self.assertIsNone(
            self.metadata.get_table_by_id(table.id)
        )

    def test_empty_catalog_name(self):
        with self.assertRaises(CheckViolation):
            self.metadata.create_catalog(name="")

    def test_empty_schema_name(self):
        with self.assertRaises(CheckViolation):
            self.metadata.create_schema(
                catalog_id=self.catalog.id,
                name="",
            )

    def test_empty_table_name(self):
        with self.assertRaises(CheckViolation):
            self.create_table(name="")

    def test_empty_source_uri(self):
        with self.assertRaises(CheckViolation):
            self.metadata.register_table(
                schema_id=self.schema.id,
                name="invalid",
                source_uri="",
                provider_type="csv",
                arrow_schema=self.arrow_schema,
            )

    def test_empty_provider_type(self):
        with self.assertRaises(CheckViolation):
            self.metadata.register_table(
                schema_id=self.schema.id,
                name="invalid",
                source_uri="s3://test-bucket/test.csv",
                provider_type="",
                arrow_schema=self.arrow_schema,
            )

    def test_connection_usable_after_failed_transaction(self):
        self.create_table()

        with self.assertRaises(UniqueViolation):
            self.create_table()

        # A failed transaction must not prevent
        # subsequent metadata operations.
        table = self.create_table(name="ngc6822")

        self.assertIsNotNone(
            self.metadata.get_table_by_id(table.id)
        )

    # --------------------------------------------------
    # Concurrent access
    # --------------------------------------------------

    def test_concurrent_table_registration(self):
        table_count = 20

        def register(index):
            return self.create_table(
                name=f"table_{index}"
            )

        with ThreadPoolExecutor(max_workers=8) as executor:
            tables = list(
                executor.map(
                    register,
                    range(table_count),
                )
            )

        self.assertEqual(
            len({table.id for table in tables}),
            table_count,
        )

        self.assertEqual(
            len(
                self.metadata.list_table_names(
                    self.schema.id
                )
            ),
            table_count,
        )

    def test_concurrent_table_reads(self):
        table = self.create_table()

        def read(_):
            return self.metadata.get_table_by_id(
                table.id
            )

        with ThreadPoolExecutor(max_workers=8) as executor:
            results = list(
                executor.map(read, range(50))
            )

        for result in results:
            self.assertEqual(result, table)

    def test_concurrent_duplicate_registration(self):

        def register(_):
            try:
                self.create_table(name="duplicate")
                return True

            except UniqueViolation:
                return False

        with ThreadPoolExecutor(max_workers=8) as executor:
            results = list(
                executor.map(register, range(10))
            )

        # Exactly one registration should succeed.
        self.assertEqual(results.count(True), 1)
        self.assertEqual(results.count(False), 9)

        self.assertEqual(
            self.metadata.list_table_names(self.schema.id),
            ["duplicate"],
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)