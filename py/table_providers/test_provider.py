from datafusion.context import SessionContext
from datafusion_py_reader import PythonTableProvider

class CatalogueReader(PythonTableProvider):
    def __init__(self, records):
        self.records = records

    def schema(self):
        return {"source_id": "int64", "catalogue": "string"}

    def rows(self):
        return self.records


ctx = SessionContext()
ctx.register_table("sources", CatalogueReader([(1, "M31"), (2, "NGC 6822")]))
ctx.sql("SELECT catalogue FROM sources WHERE source_id = 2").show()