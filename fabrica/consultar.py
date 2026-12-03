"""python -m fabrica.consultar <lago>: traduz o SQL do Athena e roda no DuckDB sobre os mesmos arquivos."""
import sys
from pathlib import Path

import duckdb
import sqlglot

SQL = Path(__file__).parents[1] / "sql"


def conectar(lago: Path) -> duckdb.DuckDBPyConnection:
    db = duckdb.connect()
    db.sql("SET TimeZone='UTC'")
    for camada in ("silver", "gold"):
        db.sql(f"CREATE SCHEMA {camada}")
        for p in (lago / camada).iterdir():
            db.sql(f"CREATE VIEW {camada}.{p.name} AS SELECT * FROM read_parquet('{p.as_posix()}/*.parquet')")
    return db


def consultar(db, nome: str) -> list[tuple]:
    return db.sql(sqlglot.transpile((SQL / f"{nome}.sql").read_text(encoding="utf-8"), read="athena", write="duckdb")[0]).fetchall()


if __name__ == "__main__":
    db = conectar(Path(sys.argv[1]))
    for f in sorted(SQL.glob("*.sql")):
        print(f.stem)
        for linha in consultar(db, f.stem):
            print("  ", *linha)
