import pyarrow as pa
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
from services.metadata_service import MetadataService
from utils.convert_utils import dataclasses_to_table

class MetadataHandler:
    COMMAND_TYPES = (
        sql.CommandGetCatalogs,
        sql.CommandGetDbSchemas,
        sql.CommandGetTables,
        sql.CommandGetTableTypes,
        sql.CommandGetPrimaryKeys,
        sql.CommandGetImportedKeys,
        sql.CommandGetExportedKeys,
        sql.CommandGetCrossReference,
    )

    def __init__(self, metadata_service: MetadataService):
        self.service = metadata_service

    @classmethod
    def supports(cls, command) -> bool:
        return isinstance(command, cls.COMMAND_TYPES)

    @staticmethod
    def optional_field(command, name):
        if command.HasField(name):
            return getattr(command, name)

        return None

    def get_schema(self, command) -> pa.Schema:
        if isinstance(command, sql.CommandGetCatalogs):
            return FLIGHT_CATALOGS_SCHEMA

        if isinstance(command, sql.CommandGetDbSchemas):
            return FLIGHT_DB_SCHEMAS_SCHEMA

        if isinstance(command, sql.CommandGetTables):
            return (
                FLIGHT_TABLES_WITH_SCHEMA
                if command.include_schema
                else FLIGHT_TABLES_SCHEMA
            )

        if isinstance(command, sql.CommandGetTableTypes):
            return FLIGHT_TABLE_TYPES_SCHEMA

        if isinstance(command, sql.CommandGetPrimaryKeys):
            return FLIGHT_PRIMARY_KEYS_SCHEMA

        if isinstance(command, (sql.CommandGetImportedKeys, sql.CommandGetExportedKeys, sql.CommandGetCrossReference)):
            return FLIGHT_FOREIGN_KEYS_SCHEMA

        raise NotImplementedError(type(command).__name__)

    def execute(self, command) -> pa.Table:
        if isinstance(command, sql.CommandGetCatalogs):
            return dataclasses_to_table(
                    self.service.list_catalogs(),
                    self.get_schema(command),
                    column_mapping={
                        "catalog_name": "name",
                    },
                )
        
        if isinstance(command, sql.CommandGetDbSchemas):
            tables = self.service.discover_schemas(
                catalog=self.optional_field(command, "catalog"),
                schema_pattern=self.optional_field(
                    command, "db_schema_filter_pattern"
                ),
            )

            return dataclasses_to_table(
                tables,
                self.get_schema(command),
            )

        if isinstance(command, sql.CommandGetTables):
            tables = self.service.discover_tables(
                catalog=self.optional_field(command, "catalog"),
                schema_pattern=self.optional_field(
                    command, "db_schema_filter_pattern"
                ),
                table_pattern=self.optional_field(
                    command, "table_name_filter_pattern"
                ),
                table_types=list(command.table_types),
            )

            return dataclasses_to_table(
                tables,
                self.get_schema(command),
                column_mapping={
                    "table_schema": lambda t: (
                        t.arrow_schema.serialize().to_pybytes()
                    ),
                } if command.include_schema else None,
            )

        if isinstance(command, sql.CommandGetTableTypes):
            return pa.Table.from_pylist(
                [{"table_type": "TABLE"}],
                schema=self.get_schema(command),
            )
        
        if isinstance(command, (sql.CommandGetPrimaryKeys, sql.CommandGetImportedKeys, sql.CommandGetExportedKeys, sql.CommandGetCrossReference)):
            return pa.Table.from_batches(
                [],
                schema=self.get_schema(command),
            )

        raise NotImplementedError(type(command).__name__)