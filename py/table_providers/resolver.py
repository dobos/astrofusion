from dataclasses import dataclass
from services.metadata_service import TableMetadata
from pyarrow import fs
from typing import Any

@dataclass(frozen=True)
class ProviderDefinition:
    provider_class: type
    config_class: type

class ProviderResolver:
    def __init__(self, filesystem: fs.FileSystem):
        self.filesystem = filesystem
        self._providers: dict[str, ProviderDefinition] = {}

    def register(self, provider_type: str, provider_class: type, config_class: type):
        if provider_type in self._providers:
            raise ValueError(f"Provider already registered: {provider_type}")

        self._providers[provider_type] = ProviderDefinition(
            provider_class=provider_class,
            config_class=config_class,
        )

    def unregister(self, provider_type: str):
        self._providers.pop(provider_type, None)

    def supported_types(self) -> set[str]:
        return self._providers.keys()

    def create_config(self, provider_type: str, config: dict[str, Any]) -> Any:

        definition = self._providers.get(provider_type)

        if definition is None:
            raise ValueError(f"Unsupported provider: {provider_type}")

        return definition.config_class(**config)

    def create(self, metadata: TableMetadata):

        definition = self._providers.get(
            metadata.provider_type
        )

        if definition is None:
            raise ValueError(f"Unsupported provider: {metadata.provider_type}")

        config = self.create_config(metadata.provider_type, metadata.provider_config)

        path = metadata.source_uri.removeprefix("s3://")

        return definition.provider_class(
            filesystem=self.filesystem,
            path=path,
            schema=metadata.arrow_schema,
            config=config,
        )