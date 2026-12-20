from enum import IntEnum
from flight_sql.proto import FlightSql_pb2 as sql

import pyarrow as pa

class ValueType(IntEnum):
    STRING = 0
    BOOL = 1
    BIGINT = 2
    INT32 = 3
    STRING_LIST = 4
    INT32_LIST_MAP = 5

# Field order determines the wire type codes. Match Arrow C++ GetSqlInfoSchema.
SQL_INFO_DENSE_UNION_TYPE = pa.dense_union([
    pa.field("string_value", pa.string(), nullable=False),
    pa.field("bool_value", pa.bool_(), nullable=False),
    pa.field("bigint_value", pa.int64(), nullable=False),
    pa.field("int32_bitmask", pa.int32(), nullable=False),
    pa.field("string_list", pa.list_(pa.string()), nullable=False),
    pa.field("int32_to_int32_list_map", pa.map_(pa.int32(), pa.list_(pa.int32())), nullable=False),
])

SQL_INFO_DICT = {
    sql.FLIGHT_SQL_SERVER_NAME: (
        ValueType.STRING, "FlightLake"
    ),
    sql.FLIGHT_SQL_SERVER_VERSION: (
        ValueType.STRING, "0.1.0"
    ),
    sql.FLIGHT_SQL_SERVER_ARROW_VERSION: (
        ValueType.STRING, pa.cpp_version
    ),
    sql.FLIGHT_SQL_SERVER_READ_ONLY: (
        ValueType.BOOL, True
    ),
    sql.FLIGHT_SQL_SERVER_SQL: (
        ValueType.BOOL, True
    ),
    sql.FLIGHT_SQL_SERVER_SUBSTRAIT: (
        ValueType.BOOL, False
    ),
    sql.FLIGHT_SQL_SERVER_TRANSACTION: (
        ValueType.INT32, sql.SQL_SUPPORTED_TRANSACTION_NONE
    ),
    sql.FLIGHT_SQL_SERVER_CANCEL: (
        ValueType.BOOL, False
    ),
    sql.SQL_DDL_CATALOG: (
        ValueType.BOOL, False
    ),
    sql.SQL_DDL_SCHEMA: (
        ValueType.BOOL, False
    ),
    sql.SQL_DDL_TABLE: (
        ValueType.BOOL, False
    ),
    sql.SQL_IDENTIFIER_CASE: (
        ValueType.INT32, sql.SQL_CASE_SENSITIVITY_LOWERCASE
    ),
    sql.SQL_IDENTIFIER_QUOTE_CHAR: (
        ValueType.STRING, '"'
    ),
    sql.SQL_QUOTED_IDENTIFIER_CASE: (
        ValueType.INT32, sql.SQL_CASE_SENSITIVITY_UNKNOWN
    ),
    sql.SQL_NULL_ORDERING: (
        ValueType.INT32, sql.SQL_NULLS_SORTED_HIGH
    ),
    sql.SQL_SUPPORTS_COLUMN_ALIASING: (
        ValueType.BOOL, True
    ),
    sql.SQL_NULL_PLUS_NULL_IS_NULL: (
        ValueType.BOOL, True
    ),
    sql.SQL_SUPPORTS_EXPRESSIONS_IN_ORDER_BY: (
        ValueType.BOOL, True
    ),
    sql.SQL_SUPPORTS_ORDER_BY_UNRELATED: (
        ValueType.BOOL, True
    ),
    sql.SQL_SUPPORTED_GROUP_BY: (
        ValueType.INT32,
        (1 << sql.SQL_GROUP_BY_UNRELATED)
        | (1 << sql.SQL_GROUP_BY_BEYOND_SELECT)
    ),
    sql.SQL_OUTER_JOINS_SUPPORT_LEVEL: (
        ValueType.INT32, sql.SQL_FULL_OUTER_JOINS
    ),
    sql.SQL_SUPPORTED_UNIONS: (
        ValueType.INT32,
        (1 << sql.SQL_UNION)
        | (1 << sql.SQL_UNION_ALL)
    ),
    sql.SQL_TRANSACTIONS_SUPPORTED: (
        ValueType.BOOL, False
    ),
    sql.SQL_SELECT_FOR_UPDATE_SUPPORTED: (
        ValueType.BOOL, False
    ),
}

def build_dense_union_array(entries):
    """Build the dense union using child-relative offsets, including empty children."""
    names, codes, offsets = [], [], []
    columns = [[] for _ in SQL_INFO_DENSE_UNION_TYPE]
    for name, (code, value) in entries:
        names.append(name)
        codes.append(int(code))
        offsets.append(len(columns[code]))
        columns[code].append(value)

    children = [
        pa.array(values, type=field.type)
        for field, values in zip(SQL_INFO_DENSE_UNION_TYPE, columns)
    ]
    # from_dense infers nullable children. Use the exact declared union type.
    union = pa.Array.from_buffers(
        SQL_INFO_DENSE_UNION_TYPE, len(names),
        [
            None,
            pa.array(codes, type=pa.int8()).buffers()[1],
            pa.array(offsets, type=pa.int32()).buffers()[1],
        ],
        children=children,
    )
    return [pa.array(names, type=pa.uint32()), union]