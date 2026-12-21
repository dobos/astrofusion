"""Run inside the container with python check_flight.py."""
import pyarrow.flight as flight
from flight_sql.proto import FlightSql_pb2 as sql
from flight_sql.protocol import pack_message


def read(client, command):
    options = flight.FlightCallOptions(timeout=10)
    descriptor = flight.FlightDescriptor.for_command(pack_message(command))
    info = client.get_flight_info(descriptor, options=options)
    return client.do_get(info.endpoints[0].ticket, options=options).read_all()


if __name__ == "__main__":
    with flight.FlightClient("grpc://127.0.0.1:8815") as client:
        client.wait_for_available(timeout=10)
        result = read(client, sql.CommandStatementQuery(query="SELECT 1 AS ok"))
        if result.to_pylist() != [{"ok": 1}]:
            raise RuntimeError(f"Unexpected result: {result}")
        print("SQL OK")
        catalogs = read(client, sql.CommandGetCatalogs())
        print("Catalog discovery OK:", catalogs.num_rows, "catalog(s)")
