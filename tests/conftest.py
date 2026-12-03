import os

os.environ["TZ"] = "UTC"  # a máquina em outro fuso não pode mudar o resultado

import pytest

from fabrica import bronze
from lago import gold, silver
from lago.job import sessao


@pytest.fixture(scope="session")
def spark():
    s = sessao()
    s.conf.set("spark.sql.shuffle.partitions", 2)
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def lago(tmp_path_factory, spark):
    raiz = tmp_path_factory.mktemp("lago")
    linhas = bronze.fabricar(raiz)
    contas = {"bronze": linhas, "silver": silver.rodar(spark, str(raiz)), "gold": gold.rodar(spark, str(raiz))}
    return raiz, contas
