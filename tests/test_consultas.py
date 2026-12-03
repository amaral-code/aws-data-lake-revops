import pytest

from fabrica import consultar
from lago.custo import bytes_lidos, dolares


@pytest.fixture(scope="module")
def db(lago):
    return consultar.conectar(lago[0])


def test_pipeline_por_semana(db):
    r = consultar.consultar(db, "01_pipeline_por_semana")
    ultimo = [x for x in r if str(x[0]) == "2026-11-30"]
    assert sum(x[2] for x in ultimo) == 94 and sum(x[3] for x in ultimo) == pytest.approx(2293920)


def test_taxa_de_ganho(db):
    r = consultar.consultar(db, "02_taxa_de_ganho")
    assert [(x[1], x[2]) for x in r] == [(45, 77), (60, 95), (86, 113), (39, 97)]


def test_canais(db):
    r = consultar.consultar(db, "03_canais")
    assert r[0][0] == "indicacao" and r[-1][0] == "email" and sum(x[1] for x in r) == 8000


def test_tempo_na_etapa_nao_conta_negocio_de_teste(db):
    r = {x[0]: x[1] for x in consultar.consultar(db, "04_tempo_na_etapa")}
    assert r["Proposta"] == 31 and len(r) == 4


def test_bytes_lidos(lago, tmp_path):
    arquivos = list((lago[0] / "silver/oportunidade").glob("*.parquet"))
    uma, duas = bytes_lidos(arquivos, ["etapa"]), bytes_lidos(arquivos, ["etapa", "valor"])
    assert 0 < uma < duas < arquivos[0].stat().st_size
    (tmp_path / "x.csv").write_bytes(b"a" * 100)
    assert bytes_lidos([tmp_path / "x.csv"], []) == 100


def test_preco_tem_minimo_de_10_mb():
    assert dolares(1) == dolares(10 * 1024**2) == pytest.approx(4.768e-5, rel=1e-3)
    assert dolares(1024**4) == 5
