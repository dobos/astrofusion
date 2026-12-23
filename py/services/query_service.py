import datafusion as df
import pyarrow as pa
from collections.abc import Generator

class QueryService:
    def __init__(self, ctx: df.SessionContext):
        self.ctx = ctx
        self.options = (
            df.SQLOptions()
                .with_allow_ddl(False)
                .with_allow_dml(False)
                .with_allow_statements(False)
        )

    def plan(self, sql: str, *, param_values: dict[str, pa.Scalar] | None = None) -> df.DataFrame:
        return self.ctx.sql(sql, options=self.options, param_values=param_values)

    def execute_stream(self, plan: df.DataFrame) -> Generator[df.RecordBatch]:
        for batch in plan.execute_stream():
            yield batch.to_pyarrow()
