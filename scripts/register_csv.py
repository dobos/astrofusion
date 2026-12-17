import argparse
import os

from dataclasses import asdict
from pathlib import PurePosixPath
from urllib.parse import unquote, urlsplit

from pyarrow import fs as pfs

from services.metadata_service import MetadataService
from table_providers.csv_provider import CSVProvider, CSVConfig

def parse_object_url(url: str) -> tuple[str, str]:
    """Extract bucket and object key from a RustFS URL."""

    parsed = urlsplit(url)

    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise ValueError("Expected an HTTP(S) RustFS object URL")

    bucket, separator, key = (
        parsed.path.lstrip("/").partition("/")
    )

    if not bucket or not separator or not key:
        raise ValueError("Expected URL path /bucket/object-key")

    return unquote(bucket), unquote(key)


def create_filesystem() -> pfs.S3FileSystem:
    endpoint = urlsplit(
        os.getenv("RUSTFS_ENDPOINT", "http://localhost:9000")
    )

    if endpoint.scheme not in {"http", "https"} or not endpoint.netloc:
        raise ValueError("Invalid RUSTFS_ENDPOINT")

    return pfs.S3FileSystem(
        access_key=os.getenv("RUSTFS_ACCESS_KEY"),
        secret_key=os.getenv("RUSTFS_SECRET_KEY"),
        endpoint_override=endpoint.netloc,
        scheme=endpoint.scheme,
        region=os.getenv("AWS_REGION", "us-east-1"),
        force_virtual_addressing=False,
    )


def main():
    parser = argparse.ArgumentParser(
        description="Register a RustFS CSV file in the metadata database"
    )

    parser.add_argument("url")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--table", default=None)
    parser.add_argument("--delimiter", default=",")
    parser.add_argument("--no-header", action="store_true")
    parser.add_argument("--comment-prefix", default=None)
    parser.add_argument("--description", default=None)

    args = parser.parse_args()

    # Resolve the source location.
    bucket, key = parse_object_url(args.url)

    path = f"{bucket}/{key}"
    source_uri = f"s3://{path}"

    table_name = args.table or PurePosixPath(key).stem

    # Initialize the provider configuration.
    config = CSVConfig(
        delimiter=args.delimiter,
        has_header=not args.no_header
    )

    # Instantiate the provider without a predefined schema.
    provider = CSVProvider(
        filesystem=create_filesystem(),
        path=path,
        schema=None,
        config=config,
    )

    # Infer the Arrow schema from the source file.
    arrow_schema = provider.schema()

    with MetadataService("host=localhost port=5432 dbname=data_lake_metadata user=rvr826 password=postgresadmin123", 1, 4) as metadata:

        # Resolve or create the catalog.
        catalog = metadata.get_catalog(args.catalog)

        if catalog is None:
            catalog = metadata.create_catalog(args.catalog)

        # Resolve or create the database schema.
        schema = metadata.get_schema(
            catalog.id,
            args.schema,
        )

        if schema is None:
            schema = metadata.create_schema(
                catalog.id,
                args.schema,
            )

        # Prevent duplicate registration.
        if metadata.table_exists(schema.id, table_name):
            parser.error(
                "Table already registered; choose another "
                "name or update it explicitly"
            )

        # Register the table definition.
        table = metadata.register_table(
            schema_id=schema.id,
            name=table_name,
            source_uri=source_uri,
            provider_type="csv",
            arrow_schema=arrow_schema,
            provider_config=asdict(config),
            description=args.description,
        )

    print(
        f"Registered: "
        f"{args.catalog}.{args.schema}.{table.name}"
    )

    print(f"Table ID: {table.id}")
    print(f"Source: {table.source_uri}")
    print(f"Arrow schema:\n{table.arrow_schema}")


if __name__ == "__main__":
    main()