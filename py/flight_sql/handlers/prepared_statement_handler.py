import re
from dataclasses import dataclass
from secrets import token_bytes
from threading import Lock
from time import monotonic
from typing import NamedTuple

import pyarrow as pa
import pyarrow.flight as flight
from datafusion import DataFrame
from google.protobuf.any_pb2 import Any
from google.protobuf.message import DecodeError

from flight_sql.proto import FlightSql_pb2 as sql
from flight_sql.protocol import pack_message


_PARAMETER_TYPES = {
    "BIGINT": pa.int64(),
    "INTEGER": pa.int32(),
    "DOUBLE": pa.float64(),
    "BOOLEAN": pa.bool_(),
    "VARCHAR": pa.string(),
}

# Keep source offsets so only actual parameter markers are rewritten.
_TOKEN = re.compile(
    r"""(?P<skip>\s+|--[^\r\n]*)
      | (?P<comment>/\*)
      | (?P<dollar_quote>\$(?:[a-zA-Z_]\w*)?\$)
      | (?P<quoted>[eE]'(?:''|\\.|[^'\\])*'|'(?:''|[^'])*'|"(?:""|[^"])*"|`(?:``|[^`])*`)
      | (?P<marker>\?|\$\w*)
      | (?P<word>[^\W\d][\w$]*)
      | (?P<symbol>.)""",
    re.VERBOSE | re.DOTALL,
)
_COMMENT_BOUNDARY = re.compile(r"/\*|\*/")


def _tokens(text: str):
    """Skip comments and keep quoted text opaque to marker detection."""
    pos = 0
    while pos < len(text):
        token = _TOKEN.match(text, pos)
        pos = token.end()
        if token.lastgroup == "skip":
            continue
        if token.lastgroup == "comment":
            depth = 1
            for boundary in _COMMENT_BOUNDARY.finditer(text, pos):
                depth += 1 if boundary.group() == "/*" else -1
                if depth == 0:
                    pos = boundary.end()
                    break
            else:
                raise pa.ArrowInvalid("Unterminated block comment")
            continue
        if token.lastgroup == "dollar_quote":
            delimiter = token.group()
            end = text.find(delimiter, pos)
            if end < 0:
                raise pa.ArrowInvalid("Unterminated dollar-quoted string")
            pos = end + len(delimiter)
        elif token.group() in ("'", '"', "`"):
            raise pa.ArrowInvalid("Unterminated SQL quote")
        yield token


def _parameters(text: str) -> tuple[str, pa.Schema]:
    """Normalize CAST(? AS type) or CAST($n AS type) to DataFusion ordinals."""
    if "?" not in text and "$" not in text:
        return text, pa.schema([])

    tokens = list(_tokens(text))
    types = {}
    parts = []
    start = 0
    style = None
    for i, token in enumerate(tokens):
        if token.lastgroup != "marker":
            continue
        marker = token.group()
        if style is None:
            style = marker[0]
        elif style != marker[0]:
            raise pa.ArrowInvalid("Cannot mix ? and numbered parameters")

        if marker == "?":
            index = len(types) + 1
        elif re.fullmatch(r"\$[1-9][0-9]*", marker) and len(marker) - 1 <= len(str(len(tokens))):
            index = int(marker[1:])
        else:
            raise pa.ArrowInvalid("Expected a positive parameter number such as $1")

        if (
            i < 2 or i + 3 >= len(tokens)
            or tokens[i - 2].group().upper() != "CAST"
            or tokens[i - 1].group() != "("
            or tokens[i + 1].group().upper() != "AS"
            or tokens[i + 3].group() != ")"
        ):
            raise pa.ArrowInvalid("Parameters require an explicit CAST(marker AS type)")
        target = tokens[i + 2].group().upper()
        if target not in _PARAMETER_TYPES:
            raise pa.ArrowInvalid(f"Unsupported parameter type: {target}")
        dtype = _PARAMETER_TYPES[target]
        if index in types and types[index] != dtype:
            raise pa.ArrowInvalid(f"Conflicting types for parameter ${index}")
        types[index] = dtype
        parts.extend((text[start:token.start()], f"${index}"))
        start = token.end()

    if types and max(types) != len(types):
        raise pa.ArrowInvalid("Parameter numbers must be contiguous starting at $1")
    parts.append(text[start:])
    schema = pa.schema([pa.field(str(i), types[i]) for i in sorted(types)])
    return "".join(parts), schema


class _Execution(NamedTuple):
    plan: DataFrame
    schema: pa.Schema


@dataclass
class _Statement:
    template: str
    parameters: pa.Schema
    output: pa.Schema
    execution: _Execution | None
    expires_at: float


def _request(action, message):
    try:
        if not Any.FromString(bytes(action.body)).Unpack(message):
            raise pa.ArrowInvalid(f"Unexpected request type for {action.type}")
    except DecodeError as exc:
        raise pa.ArrowInvalid(f"Malformed {action.type} request") from exc
    return message


class PreparedStatementHandler:
    """Hold reusable plans separately from per-execution tickets."""

    def __init__(self, *, capacity=256, idle_seconds=900, max_bind_bytes=16 * 1024 * 1024):
        self._entries: dict[bytes, _Statement] = {}
        self._lock = Lock()
        self._capacity = capacity
        self._idle = idle_seconds
        self._max_bind_bytes = max_bind_bytes

    @staticmethod
    def actions():
        return [
            flight.ActionType("CreatePreparedStatement", "Prepare a read-only query"),
            flight.ActionType("ClosePreparedStatement", "Release a prepared query"),
        ]

    @staticmethod
    def validate_direct_query(text):
        if ("?" in text or "$" in text) and any(t.lastgroup == "marker" for t in _tokens(text)):
            raise pa.ArrowInvalid("Parameters require a prepared statement")

    def _lookup(self, command, now):
        """Caller holds the lock. Only successful operations extend idle time."""
        key = command.prepared_statement_handle
        if not key:
            raise pa.ArrowInvalid("Missing prepared statement handle")
        entry = self._entries.get(key)
        if entry is None or entry.expires_at <= now:
            self._entries.pop(key, None)
            raise pa.ArrowKeyError("Prepared statement not found or expired")
        return entry

    def get_schema(self, command):
        with self._lock:
            now = monotonic()
            entry = self._lookup(command, now)
            entry.expires_at = now + self._idle
            return entry.execution.schema if entry.execution is not None else entry.output

    def resolve(self, command) -> _Execution:
        with self._lock:
            now = monotonic()
            entry = self._lookup(command, now)
            if entry.execution is None:
                raise pa.ArrowInvalid("Prepared statement parameters have not been bound")
            entry.expires_at = now + self._idle
            return entry.execution

    def _read_parameters(self, reader, parameters):
        if len(parameters) == 0:
            raise pa.ArrowInvalid("This statement takes no parameters")
        if reader.schema.types != parameters.types:
            raise pa.ArrowInvalid("Parameter count or types do not match the prepared statement")

        values = None
        size = 0
        for chunk in reader:
            batch = chunk.data
            metadata = chunk.app_metadata
            if metadata is not None:
                size += len(metadata)
            if batch is not None:
                size += batch.nbytes
            if size > self._max_bind_bytes:
                raise pa.ArrowInvalid("Parameter stream exceeds the binding size limit")
            if batch is None or batch.num_rows == 0:
                continue
            if batch.num_rows != 1 or values is not None:
                raise pa.ArrowInvalid("Expected exactly one parameter row")
            values = {}
            for i, field in enumerate(parameters):
                scalar = batch.column(i)[0]
                if not field.nullable and not scalar.is_valid:
                    raise pa.ArrowInvalid(f"Parameter {field.name} cannot be null")
                values[field.name] = scalar
        if values is None:
            raise pa.ArrowInvalid("Expected exactly one parameter row")
        return values

    def bind(self, context, command, reader, plan_query):
        with self._lock:
            entry = self._lookup(command, monotonic())
            previous = entry.execution

        # A failed stream or plan must leave the previous execution available.
        values = self._read_parameters(reader, entry.parameters)
        execution = _Execution(*plan_query(entry.template, param_values=values))

        with self._lock:
            now = monotonic()
            current = self._lookup(command, now)
            if current is not entry or current.execution is not previous:
                raise pa.ArrowInvalid("Concurrent bind changed the prepared statement")
            if context.is_cancelled():
                raise flight.FlightCancelledError("Parameter binding cancelled")
            current.execution = execution
            current.expires_at = now + self._idle

    def execute_action(self, action, plan_query):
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
        template, parameters = _parameters(req.query)
        # Typed nulls predict the output schema without binding or executing the query.
        provisional = {field.name: pa.scalar(None, type=field.type) for field in parameters}
        plan, schema = plan_query(template, param_values=provisional)
        execution = None if len(parameters) else _Execution(plan, schema)
        key = token_bytes(32)
        result = sql.ActionCreatePreparedStatementResult(
            prepared_statement_handle=key,
            dataset_schema=schema.serialize().to_pybytes(),
            parameter_schema=parameters.serialize().to_pybytes(),
            is_update=False,
        )
        with self._lock:
            now = monotonic()
            for handle, entry in list(self._entries.items()):
                if entry.expires_at <= now:
                    del self._entries[handle]
            if len(self._entries) >= self._capacity:
                raise pa.ArrowCapacityError("Too many open prepared statements")
            self._entries[key] = _Statement(
                template, parameters, schema, execution, now + self._idle
            )
        return [flight.Result(pack_message(result))]
