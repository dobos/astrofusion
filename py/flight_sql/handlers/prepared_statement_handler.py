from secrets import token_bytes
from threading import Lock
from time import monotonic

import pyarrow as pa
import pyarrow.flight as flight
from google.protobuf.any_pb2 import Any
from google.protobuf.message import DecodeError

from flight_sql.proto import FlightSql_pb2 as sql
from flight_sql.protocol import pack_message


def _request(action, message):
    try:
        if not Any.FromString(bytes(action.body)).Unpack(message):
            raise pa.ArrowInvalid(f"Unexpected request type for {action.type}")
    except DecodeError as exc:
        raise pa.ArrowInvalid(f"Malformed {action.type} request") from exc
    return message


class PreparedStatementHandler:
    """Hold reusable plans separately from per-execution tickets."""

    def __init__(self, *, capacity=256, idle_seconds=900):
        self._entries = {}
        self._lock = Lock()
        self._capacity = capacity
        self._idle = idle_seconds

    @staticmethod
    def actions():
        return [
            flight.ActionType("CreatePreparedStatement", "Prepare a parameterless query"),
            flight.ActionType("ClosePreparedStatement", "Release a prepared query"),
        ]

    def _expire(self, now):
        for key, (expiry, _, _) in list(self._entries.items()):
            if expiry <= now:
                del self._entries[key]

    def resolve(self, command):
        key = command.prepared_statement_handle
        if not key:
            raise pa.ArrowInvalid("Missing prepared statement handle")
        with self._lock:
            now = monotonic()
            self._expire(now)
            if key not in self._entries:
                raise pa.ArrowKeyError("Prepared statement not found or expired")
            _, plan, schema = self._entries[key]
            self._entries[key] = (now + self._idle, plan, schema)
            return plan, schema

    def execute_action(self, action, plan_statement):
        if action.type == "ClosePreparedStatement":
            req = _request(action, sql.ActionClosePreparedStatementRequest())
            if not req.prepared_statement_handle:
                raise pa.ArrowInvalid("Missing prepared statement handle")
            with self._lock:
                self._entries.pop(req.prepared_statement_handle, None)
            return []

        if action.type != "CreatePreparedStatement":
            raise pa.ArrowNotImplementedError(f"Unsupported Flight SQL action: {action.type}")

        req = _request(action, sql.ActionCreatePreparedStatementRequest())
        if req.transaction_id:
            raise pa.ArrowNotImplementedError("Transactions are not supported")
        plan, schema = plan_statement(sql.CommandStatementQuery(query=req.query))
        key = token_bytes(32)
        result = sql.ActionCreatePreparedStatementResult(
            prepared_statement_handle=key,
            dataset_schema=schema.serialize().to_pybytes(),
            parameter_schema=pa.schema([]).serialize().to_pybytes(),
        )
        with self._lock:
            now = monotonic()
            self._expire(now)
            if len(self._entries) >= self._capacity:
                raise pa.ArrowCapacityError("Too many open prepared statements")
            self._entries[key] = (now + self._idle, plan, schema)
        return [flight.Result(pack_message(result))]
