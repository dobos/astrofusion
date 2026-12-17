from datafusion.catalog import CatalogProvider, SchemaProvider
from uuid import UUID
from services.metadata_service import MetadataService
from schema_providers.registered_schema_provider import RegisteredSchemaProvider
from table_providers.resolver import ProviderResolver

class RegisteredCatalogProvider(CatalogProvider):
    def __init__(self, catalog_id: UUID, metadata: MetadataService, resolver: ProviderResolver):
        self.catalog_id = catalog_id
        self.metadata = metadata
        self.resolver = resolver

    def schema_names(self) -> set[str]:
        return set(self.metadata.list_schema_names(self.catalog_id))

    def schema(self, name: str) -> SchemaProvider:
        schema = self.metadata.get_schema(self.catalog_id, name)

        return RegisteredSchemaProvider(
            schema_id=schema.id,
            metadata=self.metadata,
            resolver=self.resolver,
        ) if schema is not None else None