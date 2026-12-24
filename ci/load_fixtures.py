"""Load the CI fixture CSVs into raw.* tables in a local DuckDB file.

Every column is loaded as text, the way the raw landing tables arrive in
Redshift, so the casts and regex checks in the staging models get exercised.
"""

import sys
from pathlib import Path

import duckdb

FIXTURES = Path(__file__).parent / "fixtures"


def main(db_path: str) -> None:
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(db_path)
    con.execute("create schema if not exists raw")
    for csv in sorted(FIXTURES.glob("*.csv")):
        table = csv.stem
        con.execute(
            f"create or replace table raw.{table} as "
            "select * from read_csv(?, header = true, all_varchar = true)",
            [str(csv)],
        )
        rows = con.execute(f"select count(*) from raw.{table}").fetchone()[0]
        print(f"raw.{table}: {rows} rows")
    con.close()


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "target/ci.duckdb")
