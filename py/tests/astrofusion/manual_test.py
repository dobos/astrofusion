import os
from datafusion import SessionContext
from table_providers.csv_provider import CSVProvider, CSVConfig

if __name__ == "__main__":
    ctx = SessionContext()

    csv = CSVProvider(CSVConfig(
        # source="C:\\Users\\User\\Downloads\\NGC6822_catalogue_for_pfs.dat",
        source="C:\\Sajat\\ELTE\\25-26-2\\Adattárházak és adatbászányati technológiák\\Project\\train.csv",
        size=os.path.getsize("C:\\Sajat\\ELTE\\25-26-2\\Adattárházak és adatbászányati technológiák\\Project\\train.csv"),
        delimiter=",",
        has_header=True,
        comment_prefix="#"
        )
    )

    ctx.register_table("test_csv", csv)

    ctx.sql("SELECT * FROM test_csv WHERE test_csv.\"Age\" < 30 LIMIT 10").show()