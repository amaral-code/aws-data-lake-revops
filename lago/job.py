"""Entrada do Glue e da linha de comando: --ETAPA silver|gold --RAIZ s3://balde (ou uma pasta)."""
import argparse
import json

from pyspark.sql import SparkSession


def sessao() -> SparkSession:
    return (SparkSession.builder.appName("lago").config("spark.sql.session.timeZone", "America/Sao_Paulo")
            .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS").getOrCreate())


def main(args=None) -> dict:
    p = argparse.ArgumentParser()
    p.add_argument("--ETAPA", choices=["silver", "gold"], required=True)
    p.add_argument("--RAIZ", required=True)
    # o Glue manda outros argumentos (--JOB_NAME etc.)
    a, _ = p.parse_known_args(args)
    from lago import gold, silver
    contas = {"silver": silver, "gold": gold}[a.ETAPA].rodar(sessao(), a.RAIZ)
    print(json.dumps(contas, ensure_ascii=False))
    return contas


if __name__ == "__main__":
    main()
