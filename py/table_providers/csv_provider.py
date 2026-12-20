from datafusion_py_reader import PythonTableProvider
from dataclasses import dataclass, field
import pyarrow as pa
import pyarrow.csv as pc
import pyarrow.fs as pfs

@dataclass(frozen=True)
class CSVConfig:
    delimiter: str = ","
    skip_rows: int = 0
    has_header: bool = True
    encoding: str = "utf-8"
    block_size: int = 1024 * 1024
    null_values: list[str] = field(
        default_factory=lambda: ["", "NULL"]
    )

class CSVProvider(PythonTableProvider):
    def __init__(self, filesystem: pfs.FileSystem, path: str, schema: pa.Schema = None, config: CSVConfig = None):
        self._filesystem = filesystem
        self._path = path
        self._schema = schema
        self._config = config

    def _skip_comment(self, row):
        if self._config.comment_prefix and row.text.startswith(self._config.comment_prefix):
            return 'skip'
        else:
            return 'error'
    def _open_reader(self, source):
        read_options = pc.ReadOptions(
            block_size = 1024 * 1024,
            autogenerate_column_names = not self._config.has_header,
        )

        parse_options = pc.ParseOptions(
            delimiter=self._config.delimiter,
            invalid_row_handler=self._skip_comment
        )

        return pc.open_csv(
            source,
            read_options=read_options,
            parse_options=parse_options
        )


    def schema(self):
        if self._schema is None:
            with self._filesystem.open_input_stream(self._path) as source: 
                with self._open_reader(source) as reader:
                    self._schema = reader.schema

        return self._schema

    def scan(self, projection=None, filters=None, limit=None):
        with self._filesystem.open_input_stream(self._path) as source:
            with self._open_reader(source) as reader:
                yield from reader
