from datafusion_py_reader import PythonTableProvider
from dataclasses import dataclass
from pathlib import Path
import pyarrow.csv as pc


@dataclass(frozen=True)
class CSVConfig:
    source: str | Path
    size: int
    delimiter: str | None = ","
    has_header: bool = True
    comment_prefix: str | None = None
    encoding: str = "utf-8"

class CSVProvider(PythonTableProvider):
    def __init__(self, config: CSVConfig):
        self.__config = config
        self.__schema = None

    def __skip_comment(self, row):
        if self.__config.comment_prefix and row.text.startswith(self.__config.comment_prefix):
            return 'skip'
        else:
            return 'error'

    def __open_reader(self):
        read_options = pc.ReadOptions(
            block_size = 1024,
            autogenerate_column_names = not self.__config.has_header,
        )

        parse_options = pc.ParseOptions(
            delimiter=self.__config.delimiter,
            invalid_row_handler=self.__skip_comment
        )

        return pc.open_csv(
            self.__config.source,
            read_options = read_options,
            parse_options = parse_options,
        )


    def schema(self):
        if self.__schema is None:
            with self.__open_reader() as reader:
                self.__schema = reader.schema

        return self.__schema

    def scan(self, projection=None, filters=None, limit=None):
        if limit is not None and limit <= 0:
            return []

        rows = []
        with self.__open_reader() as reader:
            for batch in reader:
                batch_rows = batch.to_pylist()

                if limit is not None:
                    batch_rows = batch_rows[:limit - len(rows)]

                rows.extend(batch_rows)

                if limit is not None and len(rows) >= limit:
                    break

        return rows