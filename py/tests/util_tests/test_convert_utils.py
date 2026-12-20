import unittest
from dataclasses import dataclass

import pyarrow as pa

from flight_sql.utils.convert_utils import dataclasses_to_table


@dataclass(frozen=True)
class SampleMetadata:
    name: str
    description: str | None


class DataclassesToTableTest(unittest.TestCase):

    def setUp(self):
        self.items = [
            SampleMetadata("m31", "Andromeda"),
            SampleMetadata("m32", None),
        ]

    def test_direct_mapping(self):
        schema = pa.schema([
            ("name", pa.string()),
            ("description", pa.string()),
        ])

        result = dataclasses_to_table(self.items, schema)

        self.assertEqual(result.num_rows, 2)
        self.assertEqual(result.schema, schema)

    def test_renamed_column(self):
        schema = pa.schema([
            ("table_name", pa.string()),
        ])

        result = dataclasses_to_table(
            self.items,
            schema,
            {"table_name": "name"},
        )

        self.assertEqual(
            result["table_name"].to_pylist(),
            ["m31", "m32"],
        )

    def test_computed_column(self):
        schema = pa.schema([
            ("name", pa.string()),
        ])

        result = dataclasses_to_table(
            self.items,
            schema,
            {"name": lambda item: item.name.upper()},
        )

        self.assertEqual(
            result["name"].to_pylist(),
            ["M31", "M32"],
        )

    def test_empty_list(self):
        schema = pa.schema([
            ("name", pa.string()),
        ])

        result = dataclasses_to_table([], schema)

        self.assertEqual(result.num_rows, 0)
        self.assertEqual(result.schema, schema)