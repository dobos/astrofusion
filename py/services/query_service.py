import datafusion as df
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

    def plan(self, sql: str) -> df.DataFrame:
        return self.ctx.sql_with_options(sql, self.options)

    def execute_stream(self, plan: df.DataFrame) -> Generator[df.RecordBatch]:
        for batch in plan.execute_stream():
            yield batch.to_pyarrow()