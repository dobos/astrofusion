from datafusion.catalog import SchemaProvider, Table
from services.metadata_service import MetadataService
from table_providers.resolver import ProviderResolver
from uuid import UUID

class RegisteredSchemaProvider(SchemaProvider):
    def __init__(self, schema_id: UUID, metadata: MetadataService, resolver: ProviderResolver):
        self.schema_id = schema_id
        self.metadata = metadata
        self.resolver = resolver

    def table_names(self) -> set[str]:
        return set(self.metadata.list_table_names(self.schema_id))

    def table_exist(self, name: str) -> bool:
        return self.metadata.table_exists(self.schema_id, name)

    def table(self, name: str) -> Table | None:
        metadata = self.metadata.get_table(self.schema_id, name)

        return Table(self.resolver.create(metadata)) if metadata is not None else None