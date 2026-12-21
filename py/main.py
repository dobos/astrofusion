import os
import pyarrow.fs as pfs
from dataclasses import dataclass
from datafusion import SessionContext
from catalog_providers.registered_catalog_provider import RegisteredCatalogProvider
from flight_sql.handlers.prepared_statement_handler import PreparedStatementHandler
from services.metadata_service import MetadataService
from services.query_service import QueryService
from table_providers.csv_provider import CSVProvider, CSVConfig
from table_providers.resolver import ProviderResolver
from flight_sql.server import FlightLakeServer
from flight_sql.tickets import TicketRegistry

@dataclass
class AppSettings:
    rustfs_endpoint: str
    rustfs_access_key: str
    rustfs_secret_key: str
    aws_region: str
    postgres_endpoint: str 
    postgres_db_user: str
    postgres_db_password: str
    postgres_db_name: str

def get_app_settings() -> AppSettings:
    return AppSettings(
        os.getenv("RUSTFS_ENDPOINT"),
        os.getenv("RUSTFS_ACCESS_KEY"),
        os.getenv("RUSTFS_SECRET_KEY"),
        os.getenv("AWS_REGION"),
        os.getenv("POSTGRES_ENDPOINT"),
        os.getenv("POSTGRES_DB_USER"),
        os.getenv("POSTGRES_DB_PASSWORD"),
        os.getenv("POSTGRES_DB_NAME"),
    )

def connection_string(app_settings: AppSettings) -> str:
    endpoint_split = app_settings.postgres_endpoint.split("//")[1].split(":")
    return f"host={endpoint_split[0]} port={endpoint_split[1]} dbname={app_settings.postgres_db_name} user={app_settings.postgres_db_user} password={app_settings.postgres_db_password}"

def main() -> None:
    # Get environment setup
    app_settings = get_app_settings()

    # Set up table provider resolver
    filesystem = pfs.S3FileSystem(
        access_key=app_settings.rustfs_access_key,
        secret_key=app_settings.rustfs_secret_key,
        endpoint_override=app_settings.rustfs_endpoint.split("//")[1],
        scheme=app_settings.rustfs_endpoint.split("//")[0].strip(':'),
        region=app_settings.aws_region,
    )

    resolver = ProviderResolver(filesystem)

    resolver.register(
        "csv",
        CSVProvider,
        CSVConfig
    )

    # Set up datafusion session context
    with MetadataService(connection_string(app_settings), min_size=1, max_size=4) as metadata_service:
        ctx = SessionContext()
        query_service = QueryService(ctx)
        ticket_registry = TicketRegistry()
        prepared_statement_handler = PreparedStatementHandler()
        
        for catalog in metadata_service.list_catalogs():
            ctx.register_catalog_provider(
                catalog.name,
                RegisteredCatalogProvider(
                    catalog_id=catalog.id,
                    metadata=metadata_service,
                    resolver=resolver,
                )
            )

        with FlightLakeServer(
            metadata_service=metadata_service,
            query_service=query_service,
            ticket_registry=ticket_registry,
            prepared_statement_handler=prepared_statement_handler,
        ) as server:
            server.serve()

if __name__ == "__main__":
    main()