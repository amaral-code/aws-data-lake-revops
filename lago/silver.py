"""Bronze para silver: confere, separa o que está ruim, tira a repetição e monta a história de cada registro."""
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .contrato import BRONZE, ETAPAS, SILVER

TETO_DE_RUINS = 0.01
NOMES = {
    "opportunity": {"id": "Id", "id_novatech": "ID_NovaTech__c", "conta_id": "AccountId", "etapa": "StageName", "valor": "Amount", "tipo": "Type", "canal": "LeadSource",
                    "criada_em": "CreatedDate", "entrou_na_etapa_em": "Entrou_na_Etapa_em__c", "fechada": "IsClosed", "ganha": "IsWon",
                    "motivo_da_perda": "Motivo_da_Perda__c", "apagada": "IsDeleted"},
    "lead": {"id": "Id", "id_novatech": "ID_NovaTech__c", "situacao": "Status", "canal": "LeadSource", "setor": "Industry", "porte": "Porte_da_Empresa__c",
             "criado_em": "CreatedDate", "convertido": "IsConverted", "convertido_em": "ConvertedDate",
             "oportunidade_convertida": "ConvertedOpportunityId", "apagado": "IsDeleted"},
}
TABELA = {"opportunity": "oportunidade", "lead": "lead"}


class LinhasRuins(Exception):
    pass


def ler(spark: SparkSession, raiz: str, objeto: str) -> DataFrame:
    esquema = ", ".join(f"`{c}` {t}" for c, t in BRONZE[objeto].items())
    return spark.read.schema(esquema).parquet(f"{raiz}/bronze/salesforce/{objeto}")


def regras(objeto: str) -> dict:
    """Motivo e condição de linha RUIM. Nulo conta como ruim: comparação com nulo não é verdadeira nem falsa."""
    r = {"sem Id": F.col("Id").isNull(), "sem SystemModstamp": F.col("SystemModstamp").isNull(), "sem IsDeleted": F.col("IsDeleted").isNull(),
         "sem data de criação": F.col("CreatedDate").isNull()}
    if objeto == "opportunity":
        r |= {"etapa desconhecida": ~F.coalesce(F.col("StageName").isin(ETAPAS), F.lit(False)),
              # registro apagado passa sem valor: a exclusão precisa chegar à silver. Na org, 5 negócios de
              # teste apagados e sem valor iam para a quarentena, e uma limpeza de mais de 1% pararia o lago
              "valor negativo ou vazio": ~F.coalesce(F.col("IsDeleted"), F.lit(False)) & F.coalesce(F.col("Amount") < 0, F.lit(True)),
              "etapa e IsClosed não batem": ~F.coalesce(F.col("IsClosed") == F.col("StageName").startswith("Fechada"), F.lit(False))}
    else:
        r |= {"convertido sem data": F.coalesce(F.col("IsConverted"), F.lit(True)) & F.col("ConvertedDate").isNull()}
    return r


def separar(bruto: DataFrame, objeto: str) -> tuple[DataFrame, DataFrame]:
    motivos = F.concat_ws("; ", *[F.when(c, F.lit(m)) for m, c in regras(objeto).items()])
    marcado = bruto.withColumn("motivo", motivos)
    return marcado.filter("motivo = ''").drop("motivo"), marcado.filter("motivo <> ''")


def versoes(boas: DataFrame, objeto: str) -> DataFrame:
    mesma = Window.partitionBy("Id", "SystemModstamp").orderBy(F.col("_extraido_em").desc())
    proxima = Window.partitionBy("Id").orderBy("SystemModstamp")
    colunas = SILVER[f"{TABELA[objeto]}_versoes"]
    return (boas.withColumn("_n", F.row_number().over(mesma)).filter("_n = 1")
            .withColumn("valido_de", F.col("SystemModstamp")).withColumn("valido_ate", F.lead("SystemModstamp").over(proxima))
            .select(*[F.col(NOMES[objeto].get(c, c)).cast(t).alias(c) for c, t in colunas.items()]))


def atual(v: DataFrame, tabela: str) -> DataFrame:
    apagado = "apagada" if tabela == "oportunidade" else "apagado"
    return v.filter(F.col("valido_ate").isNull() & ~F.col(apagado)).select(*SILVER[tabela])


def rodar(spark: SparkSession, raiz: str) -> dict:
    try:
        return _rodar(spark, raiz)
    finally:
        # sem isto, uma segunda execução na mesma sessão leria a bronze antiga da memória
        spark.catalog.clearCache()


def _rodar(spark: SparkSession, raiz: str) -> dict:
    contas, prontos = {}, []
    # confere os dois objetos antes de gravar qualquer um
    for objeto, tabela in TABELA.items():
        bruto = ler(spark, raiz, objeto).cache()
        boas, ruins = separar(bruto, objeto)
        n, r = bruto.count(), ruins.count()
        if r > n * TETO_DE_RUINS:
            raise LinhasRuins(f"{objeto}: {r} de {n} linhas")
        contas[objeto] = {"lidas": n, "ruins": r}
        prontos.append((objeto, tabela, versoes(boas, objeto).cache(), ruins))
    for objeto, tabela, v, ruins in prontos:
        v.coalesce(1).write.mode("overwrite").parquet(f"{raiz}/silver/{tabela}_versoes")
        atual(v, tabela).coalesce(1).write.mode("overwrite").parquet(f"{raiz}/silver/{tabela}")
        ruins.coalesce(1).write.mode("overwrite").parquet(f"{raiz}/quarentena/{objeto}")
        contas[objeto] |= {"versoes": v.count(), "atuais": atual(v, tabela).count()}
    return contas
