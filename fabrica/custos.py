"""python -m fabrica.custos <lago> : compara quatro formatos no tamanho de hoje e com mil vezes mais linhas."""
import sys
import tempfile
from pathlib import Path

import duckdb

from lago.custo import bytes_lidos, dolares

CONSULTA = ["etapa", "valor"]  # valor por etapa dos negócios criados num mês
MES = "2026-06"


def medir(lago: Path, vezes: int) -> list[tuple]:
    db, saida = duckdb.connect(), []
    db.sql("SET preserve_insertion_order=false; SET threads=1")
    # cópia exata comprimiria demais: o valor varia e a ordem é embaralhada
    db.sql("SELECT setseed(0.42)")
    db.sql(f"""CREATE TABLE t AS SELECT * REPLACE (id || '-' || k AS id, CASE WHEN k = 0 THEN valor ELSE round(valor * (0.5 + random()), 2) END AS valor), strftime(criada_em, '%Y-%m') AS mes, k
               FROM read_parquet('{lago.as_posix()}/silver/oportunidade/*.parquet'), range({vezes}) r(k) ORDER BY random()""")
    with tempfile.TemporaryDirectory() as d:
        d = Path(d)
        db.sql(f"COPY (SELECT * EXCLUDE (k) FROM t) TO '{(d / 'um.csv').as_posix()}' (HEADER)")
        db.sql(f"COPY (SELECT * EXCLUDE (k) FROM t) TO '{(d / 'um.parquet').as_posix()}' (FORMAT parquet, COMPRESSION zstd)")
        db.sql(f"COPY (SELECT * EXCLUDE (k) FROM t) TO '{(d / 'mes').as_posix()}' (FORMAT parquet, COMPRESSION zstd, PARTITION_BY (mes))")
        db.sql(f"COPY (SELECT * EXCLUDE (k) FROM t) TO '{(d / 'dia').as_posix()}' (FORMAT parquet, COMPRESSION zstd, PARTITION_BY (criada_em))")
        um = d / "um.parquet"
        formatos = [("CSV", [d / "um.csv"], []), ("Parquet único", [um], [*CONSULTA, "criada_em"]),
                    ("Parquet por mês", sorted((d / f"mes/mes={MES}").glob("*.parquet")), CONSULTA),
                    ("Parquet por dia", sorted((d / "dia").glob(f"criada_em={MES}-*/*.parquet")), CONSULTA)]
        for nome, arquivos, colunas in formatos:
            b = bytes_lidos(arquivos, colunas)
            pasta = d / {"CSV": "um.csv", "Parquet único": "um.parquet", "Parquet por mês": "mes", "Parquet por dia": "dia"}[nome]
            todos = [pasta] if pasta.is_file() else list(pasta.rglob("*.parquet"))
            saida.append((nome, len(todos), sum(x.stat().st_size for x in todos), b, dolares(b)))
    return saida


if __name__ == "__main__":
    for vezes in (1, 1000):
        print(f"\n### {vezes} vezes\n\n| Formato | Arquivos | Tamanho (KB) | Lido (KB) | US$ por mil consultas |\n| --- | ---: | ---: | ---: | ---: |")
        for nome, n, t, b, usd in medir(Path(sys.argv[1]), vezes):
            print(f"| {nome} | {n} | {t / 1024:.0f} | {b / 1024:.1f} | {usd * 1000:.3f} |")
