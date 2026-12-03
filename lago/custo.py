"""Quantos bytes uma consulta leria no Athena, pelo rodapé do Parquet. É cálculo, não medição."""
from pathlib import Path

import pyarrow.parquet as pq

DOLAR_POR_TB, MINIMO = 5.0, 10 * 1024**2


def bytes_lidos(arquivos: list[Path], colunas: list[str]) -> int:
    """Só as colunas pedidas. Arquivo que não é Parquet é lido inteiro."""
    n = 0
    for a in arquivos:
        if a.suffix != ".parquet":
            n += a.stat().st_size
            continue
        m = pq.read_metadata(a)
        for g in range(m.num_row_groups):
            for c in range(m.num_columns):
                coluna = m.row_group(g).column(c)
                if coluna.path_in_schema in colunas:
                    n += coluna.total_compressed_size
    return n


def dolares(b: int) -> float:
    return max(b, MINIMO) / 1024**4 * DOLAR_POR_TB
