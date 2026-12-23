import pyarrow as pa
from flight_sql.utils.sql_info_utils import SQL_INFO_DENSE_UNION_TYPE

# Table metadata schemas for the Metadata Service

METADATA_CATALOGS_SCHEMA = pa.schema([
    pa.field("id", pa.string(), nullable=False),
    pa.field("name", pa.string(), nullable=False),
    pa.field("descriptor", pa.string(), nullable=True),
])

METADATA_SCHEMAS_SCHEMA = pa.schema([
    pa.field("id", pa.string(), nullable=False),
    pa.field("catalog_id", pa.string(), nullable=False),
    pa.field("name", pa.string(), nullable=False),
    pa.field("descriptor", pa.string(), nullable=True),
])

METADATA_TABLES_SCHEMA = pa.schema([
    pa.field("id", pa.string(), nullable=False),
    pa.field("schema_id", pa.string(), nullable=False),
    pa.field("source_uri", pa.string(), nullable=False),
    pa.field("provider_type", pa.string(), nullable=False),
    pa.field("provider_config", pa.string(), nullable=False),
    pa.field("arrow_schema", pa.binary(), nullable=False),
    pa.field("created_at", pa.timestamp("us"), nullable=False),
    pa.field("updated_at", pa.timestamp("us"), nullable=False),
    pa.field("descriptor", pa.string(), nullable=True),
])

# Metadata schemas for Flight SQL commands

FLIGHT_CATALOGS_SCHEMA = pa.schema([
    pa.field("catalog_name", pa.string(), nullable=False),
])

FLIGHT_DB_SCHEMAS_SCHEMA = pa.schema([
    pa.field("catalog_name", pa.string()),
    pa.field("db_schema_name", pa.string(), nullable=False),
])

FLIGHT_TABLES_SCHEMA = pa.schema([
    pa.field("catalog_name", pa.string()),
    pa.field("db_schema_name", pa.string()),
    pa.field("table_name", pa.string(), nullable=False),
    pa.field("table_type", pa.string(), nullable=False),
])

FLIGHT_TABLES_WITH_SCHEMA = FLIGHT_TABLES_SCHEMA.append(
    pa.field("table_schema", pa.binary(), nullable=False)
)

FLIGHT_TABLE_TYPES_SCHEMA = pa.schema([
    pa.field("table_type", pa.string(), nullable=False),
])

FLIGHT_PRIMARY_KEYS_SCHEMA = pa.schema([
    pa.field("catalog_name", pa.string()),
    pa.field("db_schema_name", pa.string()),
    pa.field("table_name", pa.string(), nullable=False),
    pa.field("column_name", pa.string(), nullable=False),
    pa.field("key_name", pa.string()),
    pa.field("key_sequence", pa.int32(), nullable=False),
])

FLIGHT_FOREIGN_KEYS_SCHEMA = pa.schema([
    pa.field("pk_catalog_name", pa.string()),
    pa.field("pk_db_schema_name", pa.string()),
    pa.field("pk_table_name", pa.string(), nullable=False),
    pa.field("pk_column_name", pa.string(), nullable=False),
    pa.field("fk_catalog_name", pa.string()),
    pa.field("fk_db_schema_name", pa.string()),
    pa.field("fk_table_name", pa.string(), nullable=False),
    pa.field("fk_column_name", pa.string(), nullable=False),
    pa.field("key_sequence", pa.int32(), nullable=False),
    pa.field("fk_key_name", pa.string()),
    pa.field("pk_key_name", pa.string()),
    pa.field("update_rule", pa.uint8(), nullable=False),
    pa.field("delete_rule", pa.uint8(), nullable=False),
])

FLIGHT_SQL_INFO_SCHEMA = pa.schema([
    pa.field("info_name", pa.uint32(), nullable=False),
    pa.field("value", SQL_INFO_DENSE_UNION_TYPE, nullable=False),
])

FLIGHT_XDBC_TYPES_SCHEMA = pa.schema([
    pa.field("type_name", pa.string(), nullable=False),
    pa.field("data_type", pa.int32(), nullable=False),
    pa.field("column_size", pa.int32(), nullable=True),
    pa.field("literal_prefix", pa.string(), nullable=True),
    pa.field("literal_suffix", pa.string(), nullable=True),
    pa.field("create_params", pa.list_(pa.field("item", pa.string(), nullable=False)), nullable=True),
    pa.field("nullable", pa.int32(), nullable=False),
    pa.field("case_sensitive", pa.bool_(), nullable=False),
    pa.field("searchable", pa.int32(), nullable=False),
    pa.field("unsigned_attribute", pa.bool_(), nullable=True),
    pa.field("fixed_prec_scale", pa.bool_(), nullable=False),
    pa.field("auto_increment", pa.bool_(), nullable=True),
    pa.field("local_type_name", pa.string(), nullable=True),
    pa.field("minimum_scale", pa.int32(), nullable=True),
    pa.field("maximum_scale", pa.int32(), nullable=True),
    pa.field("sql_data_type", pa.int32(), nullable=False),
    pa.field("datetime_subcode", pa.int32(), nullable=True),
    pa.field("num_prec_radix", pa.int32(), nullable=True),
    pa.field("interval_precision", pa.int32(), nullable=True),
])