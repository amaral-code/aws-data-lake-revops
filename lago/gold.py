"""Silver para gold: as três tabelas que respondem às perguntas do negócio."""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .contrato import GOLD, NOVO_NEGOCIO


class ConversaoZerada(Exception):
    pass


def rodar(spark: SparkSession, raiz: str) -> dict:
    v = spark.read.parquet(f"{raiz}/silver/oportunidade_versoes")
    lead = spark.read.parquet(f"{raiz}/silver/lead")
    op = spark.read.parquet(f"{raiz}/silver/oportunidade")
    # o lago só sabe a história a partir da primeira carga; o último dia completo é o anterior à última
    pontas = spark.read.parquet(f"{raiz}/bronze/salesforce/opportunity").agg(
        F.date_sub(F.to_date(F.min("_extraido_em")), 1).alias("a"), F.date_sub(F.to_date(F.max("_extraido_em")), 1).alias("b"))
    dias = pontas.select(F.explode(F.sequence("a", "b")).alias("dia"))
    fim = F.to_timestamp(F.date_add("dia", 1))
    pipeline = (dias.join(v, (v.valido_de < fim) & (v.valido_ate.isNull() | (v.valido_ate >= fim)))
                .filter("NOT apagada AND NOT fechada").groupBy("dia", "etapa")
                .agg(F.count("*").alias("negocios"), F.sum("valor").alias("valor")))
    fechamento = (op.filter("fechada").groupBy(F.trunc("entrou_na_etapa_em", "month").alias("mes"))
                  .agg(F.sum(F.col("ganha").cast("bigint")).alias("ganhos"), F.sum((~F.col("ganha")).cast("bigint")).alias("perdidos"),
                       F.sum(F.when(F.col("ganha"), F.col("valor")).otherwise(0.0)).alias("valor_ganho"),
                       F.avg(F.col("ganha").cast("double")).alias("taxa_de_ganho")))
    # lead convertido pode não estar no lago: a migração (projeto 03) o carregou como conta e oportunidade, e a
    # oportunidade guarda o canal. Novo negócio com canal e sem lead que aponte para ele conta como um lead
    # convertido; o que tem lead (conversão nativa do Salesforce) já está contado pelo lead
    ligadas = lead.filter("convertido AND oportunidade_convertida IS NOT NULL").select(F.col("oportunidade_convertida").alias("id"))
    sem_lead = (op.filter(F.col("tipo").isin(NOVO_NEGOCIO) & F.col("canal").isNotNull()).join(ligadas, "id", "left_anti")
                .select("canal", F.lit(True).alias("convertido")))
    todos = lead.select("canal", "convertido").unionByName(sem_lead)
    conversao = todos.groupBy("canal").agg(F.count("*").alias("leads"), F.sum(F.col("convertido").cast("bigint")).alias("convertidos"),
                                           F.avg(F.col("convertido").cast("double")).alias("taxa"))
    total = conversao.agg(F.sum("leads").alias("l"), F.sum("convertidos").alias("c")).first()
    if total.l and not total.c:
        # 0% em todo canal não é resultado, é dado faltando: melhor parar que publicar
        raise ConversaoZerada(f"{total.l} leads e nenhum convertido, nem por lead nem por oportunidade com canal")
    contas = {}
    for nome, df in (("pipeline_diario", pipeline), ("fechamento_mensal", fechamento), ("conversao_por_canal", conversao)):
        colunas = list(GOLD[nome])
        df.select(*[F.col(c).cast(t) for c, t in GOLD[nome].items()]).coalesce(1).sortWithinPartitions(*colunas[:2]).write.mode("overwrite").parquet(f"{raiz}/gold/{nome}")
        contas[nome] = spark.read.parquet(f"{raiz}/gold/{nome}").count()
    return contas
