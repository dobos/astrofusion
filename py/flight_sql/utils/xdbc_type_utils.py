from dataclasses import dataclass

from flight_sql.proto import FlightSql_pb2 as sql


@dataclass(frozen=True, kw_only=True)
class XdbcTypeInfo:
    type_name: str
    data_type: int
    sql_data_type: int
    column_size: int | None
    literal_prefix: str | None = None
    literal_suffix: str | None = None
    create_params: list[str] | None = None
    nullable: int = sql.NULLABILITY_NULLABLE
    case_sensitive: bool = False
    searchable: int = sql.SEARCHABLE_BASIC
    unsigned_attribute: bool | None = None
    fixed_prec_scale: bool = False
    auto_increment: bool | None = None
    local_type_name: str | None = None
    minimum_scale: int | None = None
    maximum_scale: int | None = None
    datetime_subcode: int | None = None
    num_prec_radix: int | None = None
    interval_precision: int | None = None


XDBC_TYPE_INVENTORY = [
    XdbcTypeInfo(
        type_name="BIGINT",
        data_type=-5,
        sql_data_type=-5,
        column_size=19,
        unsigned_attribute=False,
        auto_increment=False,
        minimum_scale=0,
        maximum_scale=0,
        num_prec_radix=10,
    ),
    XdbcTypeInfo(
        type_name="DECIMAL",
        data_type=3,
        sql_data_type=3,
        column_size=38,
        unsigned_attribute=False,
        auto_increment=False,
        minimum_scale=0,
        maximum_scale=38,
        num_prec_radix=10,
        create_params=["precision", "scale"],
    ),
    XdbcTypeInfo(
        type_name="INTEGER",
        data_type=4,
        sql_data_type=4,
        column_size=10,
        unsigned_attribute=False,
        auto_increment=False,
        minimum_scale=0,
        maximum_scale=0,
        num_prec_radix=10,
    ),
    XdbcTypeInfo(
        type_name="DOUBLE",
        data_type=8,
        sql_data_type=8,
        column_size=53,
        unsigned_attribute=False,
        auto_increment=False,
        num_prec_radix=2,
    ),
    XdbcTypeInfo(
        type_name="VARCHAR",
        data_type=12,
        sql_data_type=12,
        column_size=None,
        literal_prefix="'",
        literal_suffix="'",
        case_sensitive=True,
        searchable=sql.SEARCHABLE_FULL,
    ),
    XdbcTypeInfo(
        type_name="DATE",
        data_type=91,
        sql_data_type=9,
        column_size=10,
        literal_prefix="DATE '",
        literal_suffix="'",
        datetime_subcode=1,
    ),
    XdbcTypeInfo(
        type_name="TIMESTAMP",
        data_type=93,
        sql_data_type=9,
        column_size=29,  # YYYY-MM-DD HH:MM:SS.fffffffff
        literal_prefix="TIMESTAMP '",
        literal_suffix="'",
        minimum_scale=0,
        maximum_scale=9,
        datetime_subcode=3,
    ),
]
