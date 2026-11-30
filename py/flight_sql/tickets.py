from dataclasses import dataclass
from threading import Lock
import pyarrow as pa
import datafusion as df
import uuid
import time

@dataclass(frozen=True)
class QueryTicket:
    plan: df.DataFrame
    schema: pa.Schema
    created_at: float
    expires_at: float
    owner: str | None


class TicketRegistry:
    def __init__(self, ttl: float = 300.0):
        self.__tickets: dict[bytes, QueryTicket] = {}
        self.__lock = Lock()
        self.__ttl = ttl

    def create(self, plan: df.DataFrame, schema: pa.Schema, owner: str | None = None) -> bytes:
        ticket_id = uuid.uuid4().bytes
        now = time.monotonic()

        ticket = QueryTicket(
            plan=plan,
            schema=schema,
            created_at=now,
            expires_at=now + self.__ttl,
            owner=owner,
        )

        with self.__lock:
            self.__tickets[ticket_id] = ticket

        return ticket_id

    def get(self, ticket_id: bytes, owner: str | None = None) -> QueryTicket | None:
        with self.__lock:
            item = self.__tickets.get(ticket_id)

            if item is None:
                return None

            if item.expires_at <= time.monotonic():
                self.__tickets.pop(ticket_id, None)
                return None

            if item.owner != owner:
                return None

            return item

    def remove(self, ticket_id: bytes) -> None:
        with self.__lock:
            self.__tickets.pop(ticket_id, None)

    def cleanup_expired(self) -> None:
        with self.__lock:
            now = time.monotonic()
            self.__tickets = {k: v for k, v in self.__tickets.items() if v.expires_at > now}