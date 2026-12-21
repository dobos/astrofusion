from dataclasses import dataclass
from datetime import datetime
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool
from typing import Any
from uuid import UUID
import pyarrow as pa

@dataclass(frozen=True)
class CatalogMetadata:
    id: UUID
    name: str
    description: str | None


@dataclass(frozen=True)
class SchemaMetadata:
    id: UUID
    catalog_id: UUID
    name: str
    description: str | None


@dataclass(frozen=True)
class TableMetadata:
    id: UUID
    schema_id: UUID
    name: str
    source_uri: str
    provider_type: str
    provider_config: dict[str, Any]
    arrow_schema: pa.Schema
    description: str | None
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class SchemaDiscoveryMetadata:
    catalog_name: str
    db_schema_name: str


@dataclass(frozen=True)
class TableDiscoveryMetadata:
    catalog_name: str
    db_schema_name: str
    table_name: str
    table_type: str
    arrow_schema: pa.Schema | None = None


class MetadataService:
    def __init__(self, conninfo: str = "", min_size: int | None = None, max_size: int | None = None):
        self.pool = ConnectionPool(
            conninfo=conninfo,
            min_size=min_size,
            max_size=max_size,
            kwargs={
                "row_factory": dict_row,
            },
            open=False,
        )

        self.pool.open()

        try:
            self.pool.wait(timeout=15)

        except Exception:
            self.pool.close()
            raise

    def close(self) -> None:
        self.pool.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()

    # --------------------------------------------------
    # Internal database helpers
    # --------------------------------------------------

    def _fetch_one(self, query: str, params: tuple = ()) -> dict | None:
        with self.pool.connection() as conn:
            return conn.execute(query, params).fetchone()

    def _fetch_all(self, query: str, params: tuple = ()) -> list[dict]:

        with self.pool.connection() as conn:
            return conn.execute(query, params).fetchall()


    def _execute(self, query: str, params: tuple = ()) -> int:
        with self.pool.connection() as conn:
            return conn.execute(query, params).rowcount

    # --------------------------------------------------
    # Arrow schema serialization
    # --------------------------------------------------

    @staticmethod
    def _serialize_schema(schema: pa.Schema) -> bytes:
        return schema.serialize().to_pybytes()

    @staticmethod
    def _deserialize_schema(data: bytes) -> pa.Schema:
        return pa.ipc.read_schema(
            pa.BufferReader(data)
        )

    @classmethod
    def _to_table_metadata(cls, row: dict) -> TableMetadata:
        data = dict(row)

        data["arrow_schema"] = cls._deserialize_schema(data["arrow_schema"])
        return TableMetadata(**data)
    
    @classmethod
    def _to_table_discovery_metadata(cls, row: dict) -> TableDiscoveryMetadata:
        data = dict(row)

        data["arrow_schema"] = cls._deserialize_schema(data["arrow_schema"])
        return TableDiscoveryMetadata(**data)

    # --------------------------------------------------
    # Catalog operations
    # --------------------------------------------------

    def create_catalog(self, name: str, description: str | None = None) -> CatalogMetadata:
        row = self._fetch_one(
            """
            INSERT INTO public.catalogs (
                name,
                description
            )
            VALUES (%s, %s)
            RETURNING *
            """,
            (name, description),
        )

        return CatalogMetadata(**row)

    def get_catalog(self, name: str) -> CatalogMetadata | None:
        row = self._fetch_one(
            """
            SELECT *
            FROM public.catalogs
            WHERE name = %s
            """,
            (name,),
        )

        return CatalogMetadata(**row) if row else None

    def list_catalogs(self) -> list[CatalogMetadata]:
        rows = self._fetch_all(
            """
            SELECT *
            FROM public.catalogs
            ORDER BY name
            """
        )

        return [CatalogMetadata(**row) for row in rows]

    def list_catalog_names(self) -> list[str]:
        rows = self._fetch_all(
            """
            SELECT name
            FROM public.catalogs
            ORDER BY name
            """
        )

        return [row["name"] for row in rows]

    def delete_catalog(self, catalog_id: UUID) -> bool:
        count = self._execute(
            """
            DELETE FROM public.catalogs
            WHERE id = %s
            """,
            (catalog_id,),
        )

        return count > 0

    # --------------------------------------------------
    # Schema operations
    # --------------------------------------------------

    def create_schema(self, catalog_id: UUID, name: str, description: str | None = None) -> SchemaMetadata:
        row = self._fetch_one(
            """
            INSERT INTO public.schemas (
                catalog_id,
                name,
                description
            )
            VALUES (%s, %s, %s)
            RETURNING *
            """,
            (catalog_id, name, description),
        )

        return SchemaMetadata(**row)

    def get_schema(self, catalog_id: UUID, name: str) -> SchemaMetadata | None:
        row = self._fetch_one(
            """
            SELECT *
            FROM public.schemas
            WHERE catalog_id = %s AND name = %s
            """,
            (catalog_id, name),
        )

        return SchemaMetadata(**row) if row else None

    def list_schemas(self, catalog_id: UUID) -> list[SchemaMetadata]:
        rows = self._fetch_all(
            """
            SELECT *
            FROM public.schemas
            WHERE catalog_id = %s
            ORDER BY name
            """,
            (catalog_id,),
        )

        return [SchemaMetadata(**row) for row in rows]

    def list_schema_names(self, catalog_id: UUID) -> list[str]:
        rows = self._fetch_all(
            """
            SELECT name
            FROM public.schemas
            WHERE catalog_id = %s
            ORDER BY name
            """,
            (catalog_id,),
        )

        return [row["name"] for row in rows]

    def discover_schemas(self, catalog: str | None = None, schema_pattern: str | None = None,) -> list[SchemaDiscoveryMetadata]:
        params = []
        query = """
            SELECT c.name AS catalog_name, s.name AS db_schema_name
            FROM public.schemas s
            JOIN public.catalogs c
                ON s.catalog_id = c.id
            WHERE 1=1
        """

        if catalog is not None:
            query += " AND c.name = %s"
            params.append(catalog)

        if schema_pattern is not None:
            query += " AND s.name LIKE %s"
            params.append(schema_pattern)

        query += " ORDER BY c.name, s.name"

        rows = self._fetch_all(query, tuple(params))
        return [SchemaDiscoveryMetadata(**row) for row in rows]

    def delete_schema(self, schema_id: UUID) -> bool:
        count = self._execute(
            """
            DELETE FROM public.schemas
            WHERE id = %s
            """,
            (schema_id,),
        )

        return count > 0

    # --------------------------------------------------
    # Table operations
    # --------------------------------------------------

    def register_table(
        self,
        schema_id: UUID,
        name: str,
        source_uri: str,
        provider_type: str,
        arrow_schema: pa.Schema,
        provider_config: dict[str, Any] | None = None,
        description: str | None = None,
    ) -> TableMetadata:

        row = self._fetch_one(
            """
            INSERT INTO public.tables (
                schema_id,
                name,
                source_uri,
                provider_type,
                provider_config,
                arrow_schema,
                description
            )
            VALUES (
                %s, %s, %s, %s, %s, %s, %s
            )
            RETURNING *
            """,
            (
                schema_id,
                name,
                source_uri,
                provider_type,
                Jsonb(
                    provider_config
                    if provider_config is not None
                    else {}
                ),
                self._serialize_schema(arrow_schema),
                description,
            ),
        )

        return self._to_table_metadata(row)

    def update_table(
        self,
        table_id: UUID,
        source_uri: str,
        provider_type: str,
        arrow_schema: pa.Schema,
        provider_config: dict[str, Any] | None = None,
        description: str | None = None,
    ) -> TableMetadata | None:
        row = self._fetch_one(
            """
            UPDATE public.tables
            SET
                source_uri = %s,
                provider_type = %s,
                provider_config = %s,
                arrow_schema = %s,
                description = %s
            WHERE id = %s
            RETURNING *
            """,
            (
                source_uri,
                provider_type,
                Jsonb(
                    provider_config
                    if provider_config is not None
                    else {}
                ),
                self._serialize_schema(arrow_schema),
                description,
                table_id,
            ),
        )

        return (self._to_table_metadata(row) if row else None)

    def get_table(self, schema_id: UUID, name: str) -> TableMetadata | None:
        row = self._fetch_one(
            """
            SELECT *
            FROM public.tables
            WHERE schema_id = %s
              AND name = %s
            """,
            (schema_id, name),
        )

        return (self._to_table_metadata(row) if row else None)

    def get_table_by_id(self, table_id: UUID) -> TableMetadata | None:
        row = self._fetch_one(
            """
            SELECT *
            FROM public.tables
            WHERE id = %s
            """,
            (table_id,),
        )

        return (self._to_table_metadata(row) if row else None)

    def list_tables(self, schema_id: UUID) -> list[TableMetadata]:
        rows = self._fetch_all(
            """
            SELECT *
            FROM public.tables
            WHERE schema_id = %s
            ORDER BY name
            """,
            (schema_id,),
        )

        return [self._to_table_metadata(row) for row in rows]

    def list_table_names(self, schema_id: UUID) -> list[str]:
        rows = self._fetch_all(
            """
            SELECT name
            FROM public.tables
            WHERE schema_id = %s
            ORDER BY name
            """,
            (schema_id,),
        )

        return [row["name"] for row in rows]

    def discover_tables(
            self,
            catalog: str | None = None,
            schema_pattern: str | None = None,
            table_pattern: str | None = None,
            table_types: list[str] | None = None,
    ) -> list[TableDiscoveryMetadata]:
        params = []
        query = """
            SELECT c.name AS catalog_name, s.name AS db_schema_name, t.name AS table_name, 'TABLE' AS table_type, t.arrow_schema
            FROM public.tables t
            JOIN public.schemas s
                ON t.schema_id = s.id
            JOIN public.catalogs c
                ON s.catalog_id = c.id
            WHERE 1=1
        """

        # Currently, only "TABLE" is supported as a table type
        if table_types and ("TABLE" not in table_types):
            return []

        if catalog is not None:
            query += " AND c.name = %s"
            params.append(catalog)

        if schema_pattern is not None:
            query += " AND s.name LIKE %s"
            params.append(schema_pattern)

        if table_pattern is not None:
            query += " AND t.name LIKE %s"
            params.append(table_pattern)


        query += " ORDER BY c.name, s.name, t.name"

        rows = self._fetch_all(query, tuple(params))
        return [self._to_table_discovery_metadata(row) for row in rows]

    def table_exists(self, schema_id: UUID, name: str) -> bool:
        row = self._fetch_one(
            """
            SELECT EXISTS (
                SELECT 1
                FROM public.tables
                WHERE schema_id = %s
                  AND name = %s
            ) AS exists
            """,
            (schema_id, name),
        )

        return row["exists"]

    def unregister_table(self, table_id: UUID) -> bool:
        count = self._execute(
            """
            DELETE FROM public.tables
            WHERE id = %s
            """,
            (table_id,),
        )

        return count > 0

    # --------------------------------------------------
    # Fully qualified table resolution
    # --------------------------------------------------

    def resolve_table(self, catalog_name: str, schema_name: str, table_name: str) -> TableMetadata | None:
        row = self._fetch_one(
            """
            SELECT t.*
            FROM public.tables t
            JOIN public.schemas s
                ON t.schema_id = s.id
            JOIN public.catalogs c
                ON s.catalog_id = c.id
            WHERE c.name = %s
              AND s.name = %s
              AND t.name = %s
            """,
            (
                catalog_name,
                schema_name,
                table_name,
            ),
        )

        return (self._to_table_metadata(row) if row else None)