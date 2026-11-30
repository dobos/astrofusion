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
        self.__filesystem = filesystem
        self.__path = path
        self.__schema = schema
        self.__config = config

    def __skip_comment(self, row):
        if self.__config.comment_prefix and row.text.startswith(self.__config.comment_prefix):
            return 'skip'
        else:
            return 'error'
    def __open_reader(self, source):
        read_options = pc.ReadOptions(
            block_size = 1024 * 1024,
            autogenerate_column_names = not self.__config.has_header,
        )

        parse_options = pc.ParseOptions(
            delimiter=self.__config.delimiter,
            invalid_row_handler=self.__skip_comment
        )

        return pc.open_csv(
            source,
            read_options=read_options,
            parse_options=parse_options
        )


    def schema(self):
        if self.__schema is None:
            with self.__filesystem.open_input_stream(self.__path) as source: 
                with self.__open_reader(source) as reader:
                    self.__schema = reader.schema

        return self.__schema

    def scan(self, projection=None, filters=None, limit=None):
        with self.__filesystem.open_input_stream(self.__path) as source:
            with self.__open_reader(source) as reader:
                yield from reader
