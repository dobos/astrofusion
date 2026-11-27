import unittest

from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

import pyarrow as pa

from flight_sql.tickets import QueryTicket, TicketRegistry


class TicketRegistryTest(unittest.TestCase):

    def setUp(self):
        self.registry = TicketRegistry(ttl=300.0)

        self.plan = object()

        self.schema = pa.schema([
            pa.field("id", pa.int64()),
            pa.field("name", pa.string()),
        ])

    def create_ticket(self, owner=None):
        return self.registry.create(
            plan=self.plan,
            schema=self.schema,
            owner=owner,
        )

    # --------------------------------------------------
    # Ticket creation
    # --------------------------------------------------

    def test_create_ticket(self):
        ticket_id = self.create_ticket()

        self.assertIsInstance(ticket_id, bytes)
        self.assertEqual(len(ticket_id), 16)

    def test_unique_ticket_ids(self):
        ticket_ids = {
            self.create_ticket()
            for _ in range(100)
        }

        self.assertEqual(len(ticket_ids), 100)

    def test_ticket_contents(self):
        ticket_id = self.create_ticket(owner="alice")

        ticket = self.registry.get(
            ticket_id,
            owner="alice",
        )

        self.assertIsInstance(ticket, QueryTicket)
        self.assertIs(ticket.plan, self.plan)
        self.assertEqual(ticket.schema, self.schema)
        self.assertEqual(ticket.owner, "alice")

        self.assertAlmostEqual(
            ticket.expires_at - ticket.created_at,
            300.0,
        )

    def test_custom_ttl(self):
        registry = TicketRegistry(ttl=60.0)

        ticket_id = registry.create(
            self.plan,
            self.schema,
        )

        ticket = registry.get(ticket_id)

        self.assertAlmostEqual(
            ticket.expires_at - ticket.created_at,
            60.0,
        )

    # --------------------------------------------------
    # Ticket retrieval
    # --------------------------------------------------

    def test_get_existing_ticket(self):
        ticket_id = self.create_ticket()

        ticket = self.registry.get(ticket_id)

        self.assertIsNotNone(ticket)
        self.assertIsInstance(ticket, QueryTicket)

    def test_get_unknown_ticket(self):
        ticket = self.registry.get(b"unknown-ticket")

        self.assertIsNone(ticket)

    # --------------------------------------------------
    # Ticket ownership
    # --------------------------------------------------

    def test_get_correct_owner(self):
        ticket_id = self.create_ticket(owner="alice")

        ticket = self.registry.get(
            ticket_id,
            owner="alice",
        )

        self.assertIsNotNone(ticket)
        self.assertEqual(ticket.owner, "alice")

    def test_get_wrong_owner(self):
        ticket_id = self.create_ticket(owner="alice")

        ticket = self.registry.get(
            ticket_id,
            owner="bob",
        )

        self.assertIsNone(ticket)

        # Unauthorized retrieval must not remove the ticket.
        self.assertIsNotNone(
            self.registry.get(ticket_id, owner="alice")
        )

    def test_get_owned_ticket_without_owner(self):
        ticket_id = self.create_ticket(owner="alice")

        self.assertIsNone(
            self.registry.get(ticket_id)
        )

    def test_get_anonymous_ticket(self):
        ticket_id = self.create_ticket()

        self.assertIsNotNone(
            self.registry.get(ticket_id, owner=None)
        )

        self.assertIsNone(
            self.registry.get(ticket_id, owner="alice")
        )

    # --------------------------------------------------
    # Ticket expiration
    # --------------------------------------------------

    @patch("flight_sql.tickets.time.monotonic")
    def test_get_valid_ticket_before_expiration(self, clock):
        clock.return_value = 1000.0

        ticket_id = self.create_ticket()

        clock.return_value = 1299.0

        self.assertIsNotNone(
            self.registry.get(ticket_id)
        )

    @patch("flight_sql.tickets.time.monotonic")
    def test_get_expired_ticket(self, clock):
        clock.return_value = 1000.0

        ticket_id = self.create_ticket()

        clock.return_value = 1301.0

        self.assertIsNone(
            self.registry.get(ticket_id)
        )

    @patch("flight_sql.tickets.time.monotonic")
    def test_expiration_boundary(self, clock):
        clock.return_value = 1000.0

        ticket_id = self.create_ticket()

        # A ticket expires exactly at expires_at.
        clock.return_value = 1300.0

        self.assertIsNone(
            self.registry.get(ticket_id)
        )

    # --------------------------------------------------
    # Ticket removal
    # --------------------------------------------------

    def test_remove_ticket(self):
        ticket_id = self.create_ticket()

        self.registry.remove(ticket_id)

        self.assertIsNone(
            self.registry.get(ticket_id)
        )

    def test_remove_unknown_ticket(self):
        # Should not raise an exception.
        self.registry.remove(b"unknown-ticket")

    def test_remove_ticket_twice(self):
        ticket_id = self.create_ticket()

        self.registry.remove(ticket_id)
        self.registry.remove(ticket_id)

        self.assertIsNone(
            self.registry.get(ticket_id)
        )

    # --------------------------------------------------
    # Expired ticket cleanup
    # --------------------------------------------------

    @patch("flight_sql.tickets.time.monotonic")
    def test_cleanup_expired(self, clock):
        clock.return_value = 1000.0

        expired_ticket = self.create_ticket()

        clock.return_value = 1200.0

        valid_ticket = self.create_ticket()

        clock.return_value = 1350.0

        self.registry.cleanup_expired()

        # Move the mocked clock back to distinguish
        # physical removal from expiration checks in get().
        clock.return_value = 1250.0

        self.assertIsNone(
            self.registry.get(expired_ticket)
        )

        self.assertIsNotNone(
            self.registry.get(valid_ticket)
        )

    @patch("flight_sql.tickets.time.monotonic")
    def test_cleanup_preserves_valid(self, clock):
        clock.return_value = 1000.0

        ticket_ids = [
            self.create_ticket()
            for _ in range(10)
        ]

        clock.return_value = 1100.0

        self.registry.cleanup_expired()

        for ticket_id in ticket_ids:
            with self.subTest(ticket_id=ticket_id):
                self.assertIsNotNone(
                    self.registry.get(ticket_id)
                )

    def test_cleanup_empty_registry(self):
        # Should not raise an exception.
        self.registry.cleanup_expired()

    # --------------------------------------------------
    # Concurrent access
    # --------------------------------------------------

    def test_concurrent_creation(self):
        ticket_count = 1000

        with ThreadPoolExecutor(max_workers=8) as executor:
            ticket_ids = list(
                executor.map(
                    lambda _: self.create_ticket(),
                    range(ticket_count),
                )
            )

        self.assertEqual(
            len(set(ticket_ids)),
            ticket_count,
        )

        for ticket_id in ticket_ids:
            self.assertIsNotNone(
                self.registry.get(ticket_id)
            )

    def test_concurrent_creation_and_cleanup(self):

        def create_and_cleanup(_):
            ticket_id = self.create_ticket()

            self.registry.cleanup_expired()

            return ticket_id

        with ThreadPoolExecutor(max_workers=8) as executor:
            ticket_ids = list(
                executor.map(
                    create_and_cleanup,
                    range(500),
                )
            )

        self.assertEqual(len(set(ticket_ids)), 500)

        for ticket_id in ticket_ids:
            self.assertIsNotNone(
                self.registry.get(ticket_id)
            )

    def test_concurrent_removal(self):
        ticket_ids = [
            self.create_ticket()
            for _ in range(500)
        ]

        with ThreadPoolExecutor(max_workers=8) as executor:
            list(
                executor.map(
                    self.registry.remove,
                    ticket_ids,
                )
            )

        for ticket_id in ticket_ids:
            self.assertIsNone(
                self.registry.get(ticket_id)
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)