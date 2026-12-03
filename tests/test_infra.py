import sys
from pathlib import Path

import yaml

from lago import contrato

INFRA = Path(__file__).parents[1] / "infra"
sys.path.insert(0, str(INFRA))
import gerar  # noqa: E402

R = gerar.template()["Resources"]


def permissoes(papel):
    for s in R[papel]["Properties"]["Policies"][0]["PolicyDocument"]["Statement"]:
        for a in [s["Action"]] if isinstance(s["Action"], str) else s["Action"]:
            for r in s["Resource"]:
                yield a, r


def test_template_gravado_e_o_gerado():
    assert (INFRA / "template.yaml").read_text(encoding="utf-8") == yaml.safe_dump(gerar.template(), allow_unicode=True, sort_keys=False, width=200)


def test_toda_tabela_do_contrato_esta_no_catalogo():
    t = {x["Properties"]["TableInput"]["Name"]: x["Properties"]["TableInput"] for x in R.values() if x["Type"] == "AWS::Glue::Table"}
    assert t.keys() == {**contrato.SILVER, **contrato.GOLD}.keys()
    for nome, colunas in {**contrato.SILVER, **contrato.GOLD}.items():
        assert [(c["Name"], c["Type"]) for c in t[nome]["StorageDescriptor"]["Columns"]] == list(colunas.items())


def test_ninguem_apaga_nem_grava_na_bronze():
    for papel in ("PapelDoGlue", "PapelDoCrawler"):
        for acao, recurso in permissoes(papel):
            assert "*" not in acao and recurso != "*"
            if acao in ("s3:PutObject", "s3:DeleteObject"):
                assert "/bronze/" not in recurso and not recurso.endswith("${Balde}/*")


def test_teto_de_bytes_e_de_tempo():
    w = R["Consultas"]["Properties"]["WorkGroupConfiguration"]
    assert w["EnforceWorkGroupConfiguration"] and w["BytesScannedCutoffPerQuery"] == 100 * 1024**2
    assert all(R[j]["Properties"]["Timeout"] == 15 and R[j]["Properties"]["MaxRetries"] == 0 for j in ("JobSilver", "JobGold"))
