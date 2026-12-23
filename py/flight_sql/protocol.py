from flight_sql.proto import FlightSql_pb2 as sql
from google.protobuf.any_pb2 import Any

SUPPORTED_COMMANDS = {
    cls.DESCRIPTOR.full_name: cls
    for cls in (
        sql.CommandStatementQuery,
        sql.TicketStatementQuery,
        sql.CommandGetSqlInfo,
        sql.CommandGetCatalogs,
        sql.CommandGetDbSchemas,
        sql.CommandGetTables,
        sql.CommandGetTableTypes,
        sql.CommandGetPrimaryKeys,
        sql.CommandGetImportedKeys,
        sql.CommandGetExportedKeys,
        sql.CommandGetCrossReference,
        sql.CommandPreparedStatementQuery,
        sql.CommandGetXdbcTypeInfo,
    )
}

def pack_message(message) -> bytes:
    envelope = Any()
    envelope.Pack(message)
    return envelope.SerializeToString()


def unpack_message(payload: bytes, message_type_o = None):
    envelope = Any()
    envelope.ParseFromString(payload)

    type_name = envelope.TypeName()
    message_type = SUPPORTED_COMMANDS.get(type_name)

    if message_type is None:
        raise NotImplementedError(
            f"Unsupported Flight SQL command: {type_name}"
        )

    message = message_type()

    if not envelope.Unpack(message):
        raise ValueError(
            f"Invalid Flight SQL command: {type_name}"
        )

    return message