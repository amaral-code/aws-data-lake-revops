"""python -m fabrica.bronze <pasta>: 31 cargas no formato da ingestão (05), a partir do gerador (01)."""
import sys
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from novatech.config import Config
from novatech.generate import generate

from lago.contrato import BRONZE

BR = ZoneInfo("America/Sao_Paulo")
PRIMEIRA, ULTIMA = date(2026, 11, 1), date(2026, 12, 1)
REPETIDAS = {date(2026, 11, 10), date(2026, 11, 17), date(2026, 11, 24)}
TESTES = 4
TIPOS = {"string": pa.string(), "boolean": pa.bool_(), "double": pa.float64(), "date": pa.date32(), "timestamp": pa.timestamp("ms", tz="UTC")}


def hora(dia, chave: str) -> datetime:
    """Das 9h às 23h de Brasília: parte cai no dia seguinte em UTC, de propósito."""
    n = sum(ord(c) for c in chave) % (14 * 60)
    return (datetime.combine(dia, time(9), BR) + timedelta(minutes=n)).astimezone(UTC)


def oportunidades(b) -> list[dict]:
    o = b["opportunities"].set_index("opportunity_id")
    saida = []
    for h in b["opportunity_stage_history"].itertuples():
        x, dia = o.loc[h.opportunity_id], h.entered_date.date()
        fechada = h.stage.startswith("Fechada")
        t = hora(dia, h.opportunity_id + h.stage)
        saida.append({"Id": "006" + h.opportunity_id[-6:].zfill(15), "IsDeleted": False, "CreatedDate": hora(x.created_date.date(), h.opportunity_id),
                      "LastModifiedDate": t, "SystemModstamp": t, "OwnerId": x.rep_id, "ID_NovaTech__c": h.opportunity_id, "AccountId": x.account_id,
                      "CampaignId": None, "StageName": h.stage, "Amount": float(x.amount), "Probability": None, "CloseDate": x.expected_close_date.date(),
                      "Type": x.type, "LeadSource": None, "IsClosed": fechada, "IsWon": h.stage == "Fechada Ganha",
                      "Motivo_da_Perda__c": x.loss_reason if h.stage == "Fechada Perdida" else None, "Entrou_na_Etapa_em__c": dia})
    for i in range(TESTES):
        # negócio de teste: criado em 5/11 e apagado em 12/11
        for dia, apagado in ((date(2026, 11, 5), False), (date(2026, 11, 12), True)):
            t = hora(dia, f"teste{i}")
            saida.append(saida[0] | {"Id": f"006TESTE{i:010d}", "ID_NovaTech__c": None, "IsDeleted": apagado, "CreatedDate": hora(date(2026, 11, 5), f"teste{i}"),
                                     "LastModifiedDate": t, "SystemModstamp": t, "Amount": 99999.0, "StageName": "Proposta", "IsClosed": False, "IsWon": False,
                                     "Entrou_na_Etapa_em__c": date(2026, 11, 5)})
    return saida


def leads(b) -> list[dict]:
    saida = []
    for x in b["leads"].itertuples():
        comum = {"Id": "00Q" + x.lead_id[-6:].zfill(15), "IsDeleted": False, "CreatedDate": hora(x.created_date.date(), x.lead_id), "OwnerId": x.owner_rep_id,
                 "ID_NovaTech__c": x.lead_id, "LeadSource": x.channel, "Industry": x.industry, "Porte_da_Empresa__c": x.company_size, "Score_do_Lead__c": None,
                 "Visitas_ao_Site__c": float(x.page_views), "Emails_Abertos__c": float(x.email_opens), "Participou_de_Webinar__c": bool(x.attended_webinar),
                 "Pediu_Demonstracao__c": bool(x.requested_demo), "ConvertedAccountId": None, "ConvertedOpportunityId": None}
        convertido = not pd.isna(x.converted_date)
        t = comum["CreatedDate"]
        saida.append(comum | {"Status": "novo" if convertido else x.status, "IsConverted": False, "ConvertedDate": None, "LastModifiedDate": t, "SystemModstamp": t})
        if convertido:
            t = max(hora(x.converted_date.date(), x.lead_id + "c"), t + timedelta(minutes=1))
            saida.append(comum | {"Status": "convertido", "IsConverted": True, "ConvertedDate": x.converted_date.date(), "LastModifiedDate": t, "SystemModstamp": t})
    return saida


def carga(raiz: Path, objeto: str, versoes: list[dict], de, ate, sufixo="") -> int:
    """Como o Salesforce responde: só a última versão de cada registro dentro da janela."""
    ultima = {}
    for v in versoes:
        if (de is None or v["SystemModstamp"] > de) and v["SystemModstamp"] <= ate and (v["Id"] not in ultima or v["SystemModstamp"] > ultima[v["Id"]]["SystemModstamp"]):
            ultima[v["Id"]] = v
    if ultima:
        extraido = ate + timedelta(minutes=5 + bool(sufixo))
        pasta = raiz / f"bronze/salesforce/{objeto}/data={extraido.astimezone(BR).date()}"
        pasta.mkdir(parents=True, exist_ok=True)
        esquema = pa.schema([(c, TIPOS[t]) for c, t in BRONZE[objeto].items()])
        pq.write_table(pa.Table.from_pylist([v | {"_extraido_em": extraido} for v in ultima.values()], esquema), pasta / f"carga{sufixo}.parquet", compression="zstd")
    return len(ultima)


def fabricar(raiz: Path) -> dict:
    b, linhas = generate(Config()), {}
    for objeto, v in (("opportunity", oportunidades(b)), ("lead", leads(b))):
        marca, dia, n = None, PRIMEIRA, 0
        while dia <= ULTIMA:
            ate = datetime.combine(dia, time(2, 55), BR).astimezone(UTC)
            de = marca - timedelta(minutes=30) if marca else None
            for sufixo in ("", "_de_novo") if dia in REPETIDAS else ("",):
                n += carga(raiz, objeto, v, de, ate, sufixo)
            marca, dia = ate, dia + timedelta(days=1)
        linhas[objeto] = n
    return linhas


if __name__ == "__main__":
    print(fabricar(Path(sys.argv[1])))
