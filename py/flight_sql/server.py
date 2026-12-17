import pyarrow as pa
import pyarrow.flight as flight
import flight_sql.protocol as proto

from datafusion import SessionContext
from services.query_service import QueryService
from flight_sql.tickets import TicketRegistry
from flight_sql.proto import FlightSql_pb2 as sql
from google.protobuf.any_pb2 import Any
from google.protobuf.message import DecodeError

class FlightSQLServer(flight.FlightServerBase):
    SERVER_LOCATION = "grpc://0.0.0.0:8815"

    def __init__(self, ctx: SessionContext, location: str = SERVER_LOCATION):
        super().__init__(location)
        self.ctx = ctx
        self.__query_service = QueryService(ctx)
        self.__ticket_registry = TicketRegistry()

    def get_flight_info(self, context: flight.ServerCallContext, descriptor: flight.FlightDescriptor) -> flight.FlightInfo:
        # 1. Validate descriptor type.
        if descriptor.descriptor_type != flight.DescriptorType.CMD:
            raise pa.ArrowInvalid("Flight SQL requires a command descriptor")

        # 2. Identify the Flight SQL command.
        envelope = Any()

        try:
            envelope.ParseFromString(descriptor.command)

        except DecodeError as exc:
            raise pa.ArrowInvalid("Malformed Flight SQL command") from exc

        if not envelope.type_url:
            raise pa.ArrowInvalid("Missing Flight SQL command type")

        if not envelope.Is(sql.CommandStatementQuery.DESCRIPTOR):
            raise pa.ArrowNotImplementedError(f"Unsupported command: {envelope.type_url}")

        try:
            command = proto.unpack_message(descriptor.command, sql.CommandStatementQuery)

        except (DecodeError, ValueError) as exc:
            raise pa.ArrowInvalid("Invalid statement query command") from exc

        # 3. Validate and plan the SQL query.
        if not command.query.strip():
            raise pa.ArrowInvalid("Empty SQL query")

        if command.transaction_id:
            raise pa.ArrowNotImplementedError("Transactions are not supported")

        try:
            plan = self.__query_service.plan(command.query)
            schema = plan.schema()

        except Exception as exc:
            raise pa.ArrowInvalid(f"Query planning failed: {exc}") from exc

        # 4. Register the planned query.
        ticket_id = self.__ticket_registry.create(plan, schema)
        statement_ticket = sql.TicketStatementQuery(statement_handle=ticket_id,)
        ticket = flight.Ticket(
            proto.pack_message(statement_ticket)
        )
        endpoint = flight.FlightEndpoint(
            ticket=ticket,
            locations=[],
        )

        return flight.FlightInfo(
            schema=schema,
            descriptor=descriptor,
            endpoints=[endpoint],
            total_records=-1,
            total_bytes=-1,
        )

    def get_schema(self, context: flight.ServerCallContext, descriptor: flight.FlightDescriptor):
        raise NotImplementedError

    def do_get(self, context: flight.ServerCallContext, ticket: flight.Ticket):
        try:
            command = proto.unpack_message(ticket.ticket, sql.TicketStatementQuery)

        except (DecodeError, ValueError) as exc:
            raise pa.ArrowInvalid("Invalid Flight SQL ticket") from exc 
            
        query = self.__ticket_registry.get(command.statement_handle)
        if query is None:
            raise pa.ArrowKeyError("Query ticket not found or expired")
        
        return flight.GeneratorStream(
            query.schema,
            self.__query_service.execute_stream(query.plan)
        )

    def do_put(self, context: flight.ServerCallContext, descriptor: flight.FlightDescriptor, reader: flight.MetadataRecordBatchReader, writer: flight.FlightMetadataWriter):
        raise NotImplementedError

    def do_action(self, context: flight.ServerCallContext, action: flight.Action):
        raise NotImplementedError

    def list_actions(self, context: flight.ServerCallContext):
        return []