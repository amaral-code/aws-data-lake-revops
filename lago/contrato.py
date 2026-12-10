"""Esquema da bronze, igual ao que a ingestão (projeto 05) grava, e das tabelas que este lago entrega."""
COMUNS = {"Id": "string", "IsDeleted": "boolean", "CreatedDate": "timestamp", "LastModifiedDate": "timestamp", "SystemModstamp": "timestamp",
          "OwnerId": "string", "ID_NovaTech__c": "string"}
BRONZE = {
    "opportunity": COMUNS | {"AccountId": "string", "CampaignId": "string", "StageName": "string", "Amount": "double", "Probability": "double",
                             "CloseDate": "date", "Type": "string", "LeadSource": "string", "IsClosed": "boolean", "IsWon": "boolean",
                             "Motivo_da_Perda__c": "string", "Entrou_na_Etapa_em__c": "date", "_extraido_em": "timestamp"},
    "lead": COMUNS | {"Status": "string", "LeadSource": "string", "Industry": "string", "IsConverted": "boolean", "ConvertedDate": "date",
                      "ConvertedAccountId": "string", "ConvertedOpportunityId": "string", "Porte_da_Empresa__c": "string", "Score_do_Lead__c": "double",
                      "Visitas_ao_Site__c": "double", "Emails_Abertos__c": "double", "Participou_de_Webinar__c": "boolean",
                      "Pediu_Demonstracao__c": "boolean", "_extraido_em": "timestamp"},
}
SILVER = {
    "oportunidade_versoes": {"id": "string", "id_novatech": "string", "conta_id": "string", "etapa": "string", "valor": "double", "tipo": "string",
                             "canal": "string",
                             "criada_em": "date", "entrou_na_etapa_em": "date", "fechada": "boolean", "ganha": "boolean", "motivo_da_perda": "string",
                             "apagada": "boolean", "valido_de": "timestamp", "valido_ate": "timestamp"},
    "lead_versoes": {"id": "string", "id_novatech": "string", "situacao": "string", "canal": "string", "setor": "string", "porte": "string",
                     "criado_em": "date", "convertido": "boolean", "convertido_em": "date", "oportunidade_convertida": "string",
                     "apagado": "boolean", "valido_de": "timestamp",
                     "valido_ate": "timestamp"},
}
SILVER |= {"oportunidade": {c: t for c, t in SILVER["oportunidade_versoes"].items() if c not in ("apagada", "valido_ate")},
           "lead": {c: t for c, t in SILVER["lead_versoes"].items() if c not in ("apagado", "valido_ate")}}
GOLD = {
    "pipeline_diario": {"dia": "date", "etapa": "string", "negocios": "bigint", "valor": "double"},
    "fechamento_mensal": {"mes": "date", "ganhos": "bigint", "perdidos": "bigint", "valor_ganho": "double", "taxa_de_ganho": "double"},
    "conversao_por_canal": {"canal": "string", "leads": "bigint", "convertidos": "bigint", "taxa": "double"},
}
# tipo da oportunidade que nasce de um lead: o rótulo do CRM e o código do gerador (bronze fabricada)
NOVO_NEGOCIO = ["Novo negócio", "novo_negocio"]
ETAPAS = ["Qualificação", "Descoberta", "Proposta", "Negociação", "Fechada Ganha", "Fechada Perdida"]
