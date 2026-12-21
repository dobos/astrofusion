import pyarrow as pa
import pyarrow.flight as flight
from google.protobuf.any_pb2 import Any
from google.protobuf.message import DecodeError, Message

import flight_sql.protocol as proto
from flight_sql.handlers.metadata_handler import MetadataHandler
from flight_sql.handlers.prepared_statement_handler import PreparedStatementHandler
from flight_sql.proto import FlightSql_pb2 as sql
from flight_sql.tickets import TicketRegistry
from services.metadata_service import MetadataService
from services.query_service import QueryService


class FlightLakeServer(flight.FlightServerBase):
    SERVER_LOCATION = "grpc://0.0.0.0:8815"

    def __init__(
        self,
        location: str = SERVER_LOCATION,
        *,
        query_service: QueryService,
        metadata_service: MetadataService,
        ticket_registry: TicketRegistry,
        prepared_statement_handler: PreparedStatementHandler,
    ):
        """Use the caller's metadata service and pool for discovery, if supplied."""
        super().__init__(location)
        self._query_service = query_service
        self._ticket_registry = ticket_registry
        self._metadata_handler = MetadataHandler(metadata_service)
        self._prepared_statement_handler = prepared_statement_handler

    @staticmethod
    def _decode(payload: bytes, *, ticket: bool = False) -> Message:
        kind = "ticket" if ticket else "command"
        if not payload:
            raise pa.ArrowInvalid(f"Empty Flight SQL {kind}")

        try:
            return proto.unpack_message(payload)
        except (DecodeError, ValueError) as exc:
            raise pa.ArrowInvalid(f"Invalid Flight SQL {kind}") from exc
        except NotImplementedError as exc:
            if ticket:
                raise pa.ArrowInvalid("Unsupported Flight SQL ticket") from exc
            # An Any with a value but no type URL is malformed. Only inspect
            # the envelope here on the unsupported-command error path.
            if not Any.FromString(payload).type_url:
                raise pa.ArrowInvalid("Missing Flight SQL command type") from exc
            raise pa.ArrowNotImplementedError(str(exc)) from exc

    @classmethod
    def _read_descriptor(cls, descriptor: flight.FlightDescriptor) -> Message:
        if descriptor.descriptor_type != flight.DescriptorType.CMD:
            raise pa.ArrowInvalid("Flight SQL requires a command descriptor")

        command = cls._decode(descriptor.command)
        if isinstance(command, sql.TicketStatementQuery):
            raise pa.ArrowInvalid("A statement ticket is only valid for DoGet")
        return command

    def _metadata_handler_for(self, command: Message) -> MetadataHandler:
        if not MetadataHandler.supports(command):
            raise pa.ArrowNotImplementedError(
                f"Unsupported Flight SQL command: {type(command).__name__}"
            )
        if self._metadata_handler is None:
            raise pa.ArrowNotImplementedError(
                "Metadata discovery requires a configured metadata_service"
            )
        return self._metadata_handler

    def _plan_statement(self, command: sql.CommandStatementQuery):
        if not command.query.strip():
            raise pa.ArrowInvalid("Empty SQL query")
        if command.transaction_id:
            raise pa.ArrowNotImplementedError("Transactions are not supported")

        try:
            plan = self._query_service.plan(command.query)
            return plan, plan.schema()
        except Exception as exc:
            raise pa.ArrowInvalid(f"Query planning failed: {exc}") from exc

    def _resolve_query(self, command: sql.CommandStatementQuery | sql.CommandPreparedStatementQuery):
        if isinstance(command, sql.CommandPreparedStatementQuery):
            return self._prepared_statement_handler.resolve(command)

        return self._plan_statement(command)

    def get_flight_info(
        self,
        context: flight.ServerCallContext,
        descriptor: flight.FlightDescriptor,
    ) -> flight.FlightInfo:
        command = self._read_descriptor(descriptor)


        if isinstance(command, (sql.CommandStatementQuery, sql.CommandPreparedStatementQuery)):
            plan, schema = self._resolve_query(command)
            ticket_id = self._ticket_registry.create(plan, schema)
            payload = proto.pack_message(sql.TicketStatementQuery(statement_handle=ticket_id))
        else:
            handler = self._metadata_handler_for(command)
            schema = handler.get_schema(command)
            # Stateless metadata tickets preserve filters and optional field presence.
            payload = descriptor.command

        endpoint = flight.FlightEndpoint(ticket=flight.Ticket(payload), locations=[])
        return flight.FlightInfo(
            schema=schema,
            descriptor=descriptor,
            endpoints=[endpoint],
            total_records=-1,
            total_bytes=-1,
        )

    def get_schema(
        self,
        context: flight.ServerCallContext,
        descriptor: flight.FlightDescriptor,
    ) -> flight.SchemaResult:
        command = self._read_descriptor(descriptor)
        if isinstance(command, (sql.CommandStatementQuery, sql.CommandPreparedStatementQuery)):
            _, schema = self._resolve_query(command)
        else:
            schema = self._metadata_handler_for(command).get_schema(command)
        return flight.SchemaResult(schema)

    def do_get(
        self,
        context: flight.ServerCallContext,
        ticket: flight.Ticket,
    ) -> flight.FlightDataStream:
        command = self._decode(ticket.ticket, ticket=True)

        if isinstance(command, sql.TicketStatementQuery):
            if not command.statement_handle:
                raise pa.ArrowInvalid("Missing statement handle")
            query = self._ticket_registry.get(command.statement_handle)
            if query is None:
                raise pa.ArrowKeyError("Query ticket not found or expired")
            return flight.GeneratorStream(
                query.schema,
                self._query_service.execute_stream(query.plan),
            )

        # A client can supply arbitrary ticket bytes. Never plan SQL in DoGet.
        if not MetadataHandler.supports(command):
            raise pa.ArrowInvalid("Expected a query ticket or metadata command")

        handler = self._metadata_handler_for(command)
        table = handler.execute(command)
        if not table.schema.equals(handler.get_schema(command)):
            raise flight.FlightServerError("Metadata response schema mismatch")
        return flight.RecordBatchStream(table)

    def do_put(
        self,
        context: flight.ServerCallContext,
        descriptor: flight.FlightDescriptor,
        reader: flight.MetadataRecordBatchReader,
        writer: flight.FlightMetadataWriter,
    ):
        raise NotImplementedError

    def do_action(self, context: flight.ServerCallContext, action: flight.Action):
        return self._prepared_statement_handler.execute_action(action, self._plan_statement)

    def list_actions(self, context: flight.ServerCallContext):
        return []
