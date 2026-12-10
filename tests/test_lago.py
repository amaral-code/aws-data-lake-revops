import json
from datetime import UTC, date, datetime, timedelta
from functools import lru_cache
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from novatech.config import Config
from novatech.generate import generate

from fabrica.bronze import TIPOS
from lago import contrato, gold, silver

T = datetime(2026, 11, 2, 15, tzinfo=UTC)
OP = {"Id": "006A", "IsDeleted": False, "CreatedDate": T, "SystemModstamp": T, "StageName": "Proposta", "Amount": 10.0, "IsClosed": False, "IsWon": False,
      "_extraido_em": T + timedelta(days=1)}
LEAD = {"Id": "00QA", "IsDeleted": False, "CreatedDate": T, "SystemModstamp": T, "Status": "novo", "IsConverted": False, "_extraido_em": T + timedelta(days=1)}


def gravar(raiz: Path, objeto, linhas):
    p = raiz / f"bronze/salesforce/{objeto}/data=2026-11-03"
    p.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(linhas, pa.schema([(c, TIPOS[t]) for c, t in contrato.BRONZE[objeto].items()])), p / f"{len(list(p.iterdir()))}.parquet")


@lru_cache
def verdade():
    """Negócios abertos por dia e etapa, direto do gerador."""
    b = generate(Config())
    valor = b["opportunities"].set_index("opportunity_id").amount
    h = b["opportunity_stage_history"].sort_values("entered_date", kind="stable")
    saida, dia = {}, date(2026, 10, 31)
    while dia <= date(2026, 11, 30):
        s = h[h.entered_date.dt.date <= dia].groupby("opportunity_id").stage.last()
        for op, etapa in s[~s.str.startswith("Fechada")].items():
            n, v = saida.get((dia, etapa), (0, 0.0))
            saida[dia, etapa] = (n + 1, v + valor[op])
        dia += timedelta(days=1)
    return saida


def ler(raiz, caminho):
    return pq.read_table(raiz / caminho).to_pylist()


def test_pipeline_dos_31_dias_igual_ao_gerador(lago):
    obtido = {(x["dia"], x["etapa"]): (x["negocios"], x["valor"]) for x in ler(lago[0], "gold/pipeline_diario")}
    # os negócios de teste existiram de 5 a 11 de novembro: o passado não muda porque foram apagados depois
    esperado = dict(verdade())
    for d in range(5, 12):
        n, v = esperado[date(2026, 11, d), "Proposta"]
        esperado[date(2026, 11, d), "Proposta"] = (n + 4, v + 4 * 99999.0)
    assert len({d for d, _ in obtido}) == 31
    assert obtido.keys() == esperado.keys()
    for k in esperado:
        assert obtido[k][0] == esperado[k][0] and obtido[k][1] == pytest.approx(esperado[k][1]), k


def test_silver_atual_igual_ao_gerador(lago):
    b = generate(Config())
    o = {x["id_novatech"]: (x["etapa"], x["valor"]) for x in ler(lago[0], "silver/oportunidade")}
    assert o == {x.opportunity_id: (x.stage, x.amount) for x in b["opportunities"].itertuples()}
    assert {x["id_novatech"] for x in ler(lago[0], "silver/lead") if x["convertido"]} == set(b["leads"].dropna(subset="converted_date").lead_id)


def test_fechamento_e_conversao_iguais_ao_gerador(lago):
    b = generate(Config())
    f = ler(lago[0], "gold/fechamento_mensal")
    assert sum(x["ganhos"] for x in f) == 699 and sum(x["perdidos"] for x in f) == 1101
    o = b["opportunities"]
    assert sum(x["valor_ganho"] for x in f) == pytest.approx(o[o.stage == "Fechada Ganha"].amount.sum())
    c = {x["canal"]: (x["leads"], x["convertidos"]) for x in ler(lago[0], "gold/conversao_por_canal")}
    assert c == {k: (len(g), g.converted_date.notna().sum()) for k, g in b["leads"].groupby("channel")}


def test_rodar_de_novo_nao_muda_nada(lago, spark):
    antes = {p: sorted(map(str, ler(lago[0], p))) for p in [*(f"silver/{t}" for t in contrato.SILVER), *(f"gold/{t}" for t in contrato.GOLD)]}
    assert silver.rodar(spark, str(lago[0])) == lago[1]["silver"] and gold.rodar(spark, str(lago[0])) == lago[1]["gold"]
    assert {p: sorted(map(str, ler(lago[0], p))) for p in antes} == antes


def test_bronze_lida_direto_contaria_demais(lago):
    n = lago[1]["silver"]["opportunity"]
    assert n["lidas"] == lago[1]["bronze"]["opportunity"] > n["versoes"] > n["atuais"] == 1894


def test_tabelas_com_as_colunas_do_contrato(lago):
    for camada, tabelas in (("silver", contrato.SILVER), ("gold", contrato.GOLD)):
        for t, colunas in tabelas.items():
            assert pq.read_table(lago[0] / camada / t).schema.names == list(colunas)


def test_versao_atrasada_e_empate(tmp_path, spark):
    h = timedelta(hours=1)
    gravar(tmp_path, "opportunity", [OP | {"SystemModstamp": T + h, "StageName": "Negociação"}])
    # chega depois uma versão mais velha, e a mesma versão com outro conteúdo
    gravar(tmp_path, "opportunity", [OP | {"_extraido_em": T + timedelta(days=2)}])
    gravar(tmp_path, "opportunity", [OP | {"SystemModstamp": T + h, "StageName": "Negociação", "Amount": 20.0, "_extraido_em": T + timedelta(days=2)}])
    gravar(tmp_path, "lead", [LEAD])
    silver.rodar(spark, str(tmp_path))
    v = sorted(ler(tmp_path, "silver/oportunidade_versoes"), key=lambda x: x["valido_de"])
    assert [(x["etapa"], x["valor"]) for x in v] == [("Proposta", 10.0), ("Negociação", 20.0)]
    assert v[0]["valido_ate"] == v[1]["valido_de"] and v[1]["valido_ate"] is None


def test_apagado_e_restaurado(tmp_path, spark):
    gravar(tmp_path, "opportunity", [OP, OP | {"IsDeleted": True, "SystemModstamp": T + timedelta(hours=1)}, OP | {"SystemModstamp": T + timedelta(hours=2)},
                                     OP | {"Id": "006B"}, OP | {"Id": "006B", "IsDeleted": True, "SystemModstamp": T + timedelta(hours=1)}])
    gravar(tmp_path, "lead", [LEAD])
    silver.rodar(spark, str(tmp_path))
    assert [x["id"] for x in ler(tmp_path, "silver/oportunidade")] == ["006A"]
    assert len(ler(tmp_path, "silver/oportunidade_versoes")) == 5


@pytest.mark.parametrize("defeito, motivo", [({"Id": None}, "sem Id"), ({"Amount": -1.0}, "valor"), ({"Amount": None}, "valor"), ({"StageName": "Outra"}, "etapa desconhecida"),
                                             ({"StageName": None}, "etapa"), ({"IsClosed": True}, "IsClosed"), ({"IsClosed": None}, "IsClosed"),
                                             ({"SystemModstamp": None}, "SystemModstamp"), ({"IsDeleted": None}, "IsDeleted"), ({"CreatedDate": None}, "criação")])
def test_linha_ruim_vai_para_a_quarentena(defeito, motivo, spark):
    esquema = ", ".join(f"`{c}` {t}" for c, t in contrato.BRONZE["opportunity"].items())
    df = spark.createDataFrame([{**dict.fromkeys(contrato.BRONZE["opportunity"]), **OP, **defeito}], esquema)
    boas, ruins = silver.separar(df, "opportunity")
    assert boas.count() == 0 and motivo in ruins.first()["motivo"]


def test_um_por_cento_passa_mais_que_isso_para_antes_de_gravar(tmp_path, spark):
    muitas = [OP | {"Id": f"006{i:03d}"} for i in range(99)]
    gravar(tmp_path, "opportunity", [*muitas, OP | {"Amount": -1.0}])
    gravar(tmp_path, "lead", [LEAD])
    assert silver.rodar(spark, str(tmp_path))["opportunity"] == {"lidas": 100, "ruins": 1, "versoes": 99, "atuais": 99}
    antes = sorted(p.name for p in (tmp_path / "silver/oportunidade").iterdir())
    gravar(tmp_path, "opportunity", [OP | {"Id": "006Z", "Amount": -1.0}])
    with pytest.raises(silver.LinhasRuins, match="2 de 101"):
        silver.rodar(spark, str(tmp_path))
    assert sorted(p.name for p in (tmp_path / "silver/oportunidade").iterdir()) == antes


def test_lead_ruim_tambem_impede_gravar_oportunidade(tmp_path, spark):
    gravar(tmp_path, "opportunity", [OP])
    gravar(tmp_path, "lead", [LEAD | {"IsConverted": True}])
    with pytest.raises(silver.LinhasRuins, match="lead"):
        silver.rodar(spark, str(tmp_path))
    assert not (tmp_path / "silver").exists()


def test_tipo_trocado_na_bronze_falha(tmp_path, spark):
    p = tmp_path / "bronze/salesforce/opportunity/data=2026-11-03"
    p.mkdir(parents=True)
    pq.write_table(pa.table({"Id": ["006A"], "Amount": ["dez"]}), p / "x.parquet")
    with pytest.raises(Exception, match="(?i)parquet|column|convert"):
        silver.ler(spark, str(tmp_path), "opportunity").select("Amount").collect()


def test_fechado_as_23h_e_do_mesmo_dia(lago):
    x = [v for v in ler(lago[0], "silver/oportunidade_versoes") if v["valido_de"].astimezone(UTC).hour < 3]
    assert len(x) > 50
    assert all(v["entrou_na_etapa_em"] == (v["valido_de"].astimezone(UTC) - timedelta(hours=3)).date() for v in x)


def test_job_aceita_os_argumentos_do_glue(lago, capsys):
    from lago import job
    job.main(["--ETAPA", "gold", "--RAIZ", str(lago[0]), "--JOB_NAME", "x"])
    assert json.loads(capsys.readouterr().out.splitlines()[-1]) == lago[1]["gold"]


def test_apagado_sem_valor_chega_a_silver(tmp_path, spark):
    # na org, negócio de teste apagado vem sem valor; ir para a quarentena escondia a exclusão
    gravar(tmp_path, "opportunity", [OP, OP | {"IsDeleted": True, "Amount": None, "SystemModstamp": T + timedelta(hours=1)}])
    gravar(tmp_path, "lead", [LEAD])
    assert silver.rodar(spark, str(tmp_path))["opportunity"] == {"lidas": 2, "ruins": 0, "versoes": 2, "atuais": 0}


def test_conversao_conta_o_novo_negocio_quando_o_lead_nao_esta_no_lago(tmp_path, spark):
    # como a migração (03) carrega: lead convertido vira conta e oportunidade, e só a oportunidade tem o canal
    leads = [LEAD | {"Id": f"00Q{i}", "LeadSource": "E-mail"} for i in range(3)]
    # conversão nativa: o lead aponta para a oportunidade, que não pode contar duas vezes
    leads.append(LEAD | {"Id": "00QN", "LeadSource": "Evento", "IsConverted": True, "ConvertedDate": date(2026, 11, 2), "ConvertedOpportunityId": "006N"})
    gravar(tmp_path, "lead", leads)
    gravar(tmp_path, "opportunity", [OP | {"Type": "Novo negócio", "LeadSource": "E-mail"}, OP | {"Id": "006X", "Type": "Expansão", "LeadSource": "E-mail"},
                                     OP | {"Id": "006N", "Type": "Novo negócio", "LeadSource": "Evento"}])
    silver.rodar(spark, str(tmp_path))
    gold.rodar(spark, str(tmp_path))
    c = {x["canal"]: (x["leads"], x["convertidos"]) for x in ler(tmp_path, "gold/conversao_por_canal")}
    assert c == {"E-mail": (4, 1), "Evento": (1, 1)}


def test_conversao_zerada_para_antes_de_publicar(tmp_path, spark):
    gravar(tmp_path, "lead", [LEAD | {"Id": f"00Q{i}", "LeadSource": "E-mail"} for i in range(3)])
    gravar(tmp_path, "opportunity", [OP | {"Type": "Expansão", "LeadSource": "E-mail"}])
    silver.rodar(spark, str(tmp_path))
    with pytest.raises(gold.ConversaoZerada, match="3 leads"):
        gold.rodar(spark, str(tmp_path))
    assert not (tmp_path / "gold").exists()
