"""O lago com a bronze de verdade, e não a fabricada.

A bronze fabricada (fabrica/bronze.py) usa os valores do gerador. A real sai da org pela
ingestão do projeto 05, com os valores do CRM e sem os leads convertidos, que a migração
(projeto 03) carregou como conta e oportunidade. Este experimento roda silver e gold sobre
a real e compara com a verdade do gerador.

    # 1. no projeto 05, a mesma consulta e o mesmo Parquet da Lambda, só leitura:
    python -m ferramentas.na_org <alias> --guardar <pasta>
    # 2. aqui, com Spark (Java 17):
    python experimentos/bronze_real.py <pasta>        # grava resultados/bronze_real.json
"""
import json
import sys
from pathlib import Path

from novatech.config import Config
from novatech.generate import generate
from pyspark.sql import functions as F

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))

from lago import gold, silver  # noqa: E402
from lago.job import sessao  # noqa: E402

# o de-para da migração (projeto 03): nome no CRM -> código do gerador
CANAL = {"Google Ads": "google_ads", "LinkedIn Ads": "linkedin_ads", "E-mail": "email", "Webinar": "webinar",
         "Evento": "evento", "Indicação": "indicacao", "Orgânico": "organico"}


def main(pasta: str) -> None:
    spark = sessao()
    contas = {"silver": silver.rodar(spark, pasta), "gold": gold.rodar(spark, pasta)}
    q = spark.read.parquet(f"{pasta}/quarentena/opportunity")
    quarentena = [r.asDict() for r in q.groupBy("motivo", "IsDeleted").count().collect()]
    p = spark.read.parquet(f"{pasta}/gold/pipeline_diario").agg(F.sum("negocios").alias("n"), F.sum("valor").alias("v")).first()
    conv = {r.canal: (r.leads, r.convertidos, round(100 * r.taxa, 1))
            for r in spark.read.parquet(f"{pasta}/gold/conversao_por_canal").collect()}

    leads = generate(Config())["leads"]
    verdade = leads.groupby("channel").converted_date.apply(lambda s: round(100 * s.notna().mean(), 1)).to_dict()
    canais = [{"canal": c, "leads_no_lago": conv.get(c, (0, 0, 0))[0], "convertidos": conv.get(c, (0, 0, 0))[1],
               "taxa_no_lago": conv.get(c, (0, 0, 0))[2], "taxa_verdadeira": verdade[cod]} for c, cod in CANAL.items()]
    r = {"contas": contas, "quarentena_oportunidades": quarentena,
         "pipeline_aberto": {"negocios": int(p.n), "valor": float(p.v)}, "conversao_por_canal": canais}
    (RAIZ / "resultados").mkdir(exist_ok=True)
    (RAIZ / "resultados" / "bronze_real.json").write_text(json.dumps(r, ensure_ascii=False, indent=2, default=str) + "\n",
                                                          encoding="utf-8", newline="\n")
    print(json.dumps(r, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main(sys.argv[1])
