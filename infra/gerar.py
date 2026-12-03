"""python infra/gerar.py: escreve infra/template.yaml. As colunas saem do contrato, para não existirem em dois lugares."""
import sys
from pathlib import Path

import yaml

AQUI = Path(__file__).parent
sys.path.insert(0, str(AQUI.parent))
from lago.contrato import GOLD, SILVER  # noqa: E402


class Sub(str):
    pass


class Ref(str):
    pass


yaml.SafeDumper.add_representer(Sub, lambda d, x: d.represent_scalar("!Sub", str(x)))
yaml.SafeDumper.add_representer(Ref, lambda d, x: d.represent_scalar("!Ref", str(x)))
yaml.SafeDumper.ignore_aliases = lambda *a: True


def tabela(camada: str, nome: str, colunas: dict) -> dict:
    return {"Type": "AWS::Glue::Table", "Properties": {"CatalogId": Ref("AWS::AccountId"), "DatabaseName": Ref(f"Banco{camada.title()}"), "TableInput": {
        "Name": nome, "TableType": "EXTERNAL_TABLE", "Parameters": {"classification": "parquet"}, "StorageDescriptor": {
            "Columns": [{"Name": c, "Type": t} for c, t in colunas.items()], "Location": Sub(f"s3://${{Balde}}/{camada}/{nome}/"),
            "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
            "SerdeInfo": {"SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"}}}}}


def papel(servico: str, *permissoes) -> dict:
    return {"Type": "AWS::IAM::Role", "Properties": {
        "AssumeRolePolicyDocument": {"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Principal": {"Service": servico}, "Action": "sts:AssumeRole", "Condition": {"StringEquals": {"aws:SourceAccount": Ref("AWS::AccountId")}}}]},
        "Policies": [{"PolicyName": "lago", "PolicyDocument": {"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": a, "Resource": [Sub(x) for x in r]} for a, r in permissoes]}}]}}


def job(etapa: str) -> dict:
    return {"Type": "AWS::Glue::Job", "Properties": {
        "Name": f"novatech-{etapa}", "Role": Sub("${PapelDoGlue.Arn}"), "GlueVersion": "5.0", "WorkerType": "G.1X", "NumberOfWorkers": 2,
        # dois minutos bastam; o teto evita job preso cobrando até o limite padrão
        "Timeout": 15, "MaxRetries": 0, "ExecutionProperty": {"MaxConcurrentRuns": 1},
        "Command": {"Name": "glueetl", "PythonVersion": "3", "ScriptLocation": Sub("s3://${Balde}/codigo/job.py")},
        "DefaultArguments": {"--ETAPA": etapa, "--RAIZ": Sub("s3://${Balde}"), "--extra-py-files": Sub("s3://${Balde}/codigo/lago.zip"),
                             "--enable-metrics": "true", "--job-bookmark-option": "job-bookmark-disable"}}}


def s3(*pastas):
    return [f"arn:${{AWS::Partition}}:s3:::${{Balde}}/{p}/*" for p in pastas]


BALDE = "arn:${AWS::Partition}:s3:::${Balde}"
GLUE = "arn:${AWS::Partition}:glue:${AWS::Region}:${AWS::AccountId}:"
LOGS = ["arn:${AWS::Partition}:logs:${AWS::Region}:${AWS::AccountId}:log-group:/aws-glue/*"]
# conta nova da AWS pode ter o Glue fechado: o catálogo e o Athena não dependem dele
OPCIONAIS = {"ComCrawler": ["PapelDoCrawler", "Crawler", "AgendaDoCrawler"],
             "ComJobs": ["PapelDoGlue", "JobSilver", "JobGold", "Agenda", "DepoisDaSilver", "Avisos", "AvisosPolitica", "JobFalhou"]}


def template() -> dict:
    r = {f"Banco{c.title()}": {"Type": "AWS::Glue::Database", "Properties": {"CatalogId": Ref("AWS::AccountId"), "DatabaseInput": {"Name": c}}}
         for c in ("bronze", "silver", "gold")}
    for camada, tabelas in (("silver", SILVER), ("gold", GOLD)):
        for nome, colunas in tabelas.items():
            r["Tabela" + "".join(p.title() for p in nome.split("_"))] = tabela(camada, nome, colunas)
    r |= {
        "PapelDoGlue": papel("glue.amazonaws.com", ("s3:GetObject", s3("bronze", "silver", "gold", "quarentena", "codigo")),
                             # sobrescrever uma pasta é apagar e gravar; a bronze ninguém apaga
                             (["s3:PutObject", "s3:DeleteObject"], s3("silver", "gold", "quarentena")), ("s3:ListBucket", [BALDE]),
                             (["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"], LOGS)),
        "PapelDoCrawler": papel("glue.amazonaws.com", ("s3:GetObject", s3("bronze")), ("s3:ListBucket", [BALDE]),
                                (["glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:CreateTable", "glue:UpdateTable", "glue:GetPartitions", "glue:BatchGetPartition",
                                  "glue:BatchCreatePartition", "glue:UpdatePartition"], [GLUE + "catalog", GLUE + "database/bronze", GLUE + "table/bronze/*"]),
                                (["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"], LOGS)),
        "Crawler": {"Type": "AWS::Glue::Crawler", "Properties": {
            "Name": "novatech-bronze", "Role": Sub("${PapelDoCrawler.Arn}"), "DatabaseName": Ref("BancoBronze"),
            "Targets": {"S3Targets": [{"Path": Sub(f"s3://${{Balde}}/bronze/salesforce/{o}/")} for o in ("opportunity", "lead")]},
            "RecrawlPolicy": {"RecrawlBehavior": "CRAWL_NEW_FOLDERS_ONLY"},
            "SchemaChangePolicy": {"UpdateBehavior": "LOG", "DeleteBehavior": "LOG"}}},
        "JobSilver": job("silver"), "JobGold": job("gold"),
        "Agenda": {"Type": "AWS::Glue::Trigger", "Properties": {
            # 4h de Brasília: a ingestão roda às 3h
            "Type": "SCHEDULED", "Schedule": "cron(0 7 * * ? *)", "StartOnCreation": True,
            "Actions": [{"JobName": Ref("JobSilver")}]}},
        # cada execução do Crawler cobra no mínimo 10 minutos: todo dia, custaria mais que os dois jobs juntos
        "AgendaDoCrawler": {"Type": "AWS::Glue::Trigger", "Properties": {"Type": "SCHEDULED", "Schedule": "cron(0 8 ? * MON *)", "StartOnCreation": True,
                                                                          "Actions": [{"CrawlerName": Ref("Crawler")}]}},
        "DepoisDaSilver": {"Type": "AWS::Glue::Trigger", "Properties": {
            "Type": "CONDITIONAL", "StartOnCreation": True, "Actions": [{"JobName": Ref("JobGold")}],
            "Predicate": {"Conditions": [{"JobName": Ref("JobSilver"), "LogicalOperator": "EQUALS", "State": "SUCCEEDED"}]}}},
        "Consultas": {"Type": "AWS::Athena::WorkGroup", "Properties": {"Name": "novatech", "WorkGroupConfiguration": {
            "EnforceWorkGroupConfiguration": True, "BytesScannedCutoffPerQuery": 100 * 1024**2, "PublishCloudWatchMetricsEnabled": True,
            "EngineVersion": {"SelectedEngineVersion": "Athena engine version 3"},
            "ResultConfiguration": {"OutputLocation": Sub("s3://${Balde}/athena/"), "EncryptionConfiguration": {"EncryptionOption": "SSE_S3"}}}}},
        "Avisos": {"Type": "AWS::SNS::Topic", "Properties": {"Subscription": [{"Protocol": "email", "Endpoint": Ref("EmailDoAlarme")}]}},
        "AvisosPolitica": {"Type": "AWS::SNS::TopicPolicy", "Properties": {"Topics": [Ref("Avisos")], "PolicyDocument": {"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Principal": {"Service": "events.amazonaws.com"}, "Action": "sns:Publish", "Resource": Ref("Avisos")}]}}},
        "JobFalhou": {"Type": "AWS::Events::Rule", "Properties": {
            "EventPattern": {"source": ["aws.glue"], "detail-type": ["Glue Job State Change"],
                             "detail": {"jobName": ["novatech-silver", "novatech-gold"], "state": ["FAILED", "TIMEOUT", "ERROR"]}},
            "Targets": [{"Arn": Ref("Avisos"), "Id": "email"}]}}}
    for condicao, nomes in OPCIONAIS.items():
        for nome in nomes:
            r[nome]["Condition"] = condicao
    return {"AWSTemplateFormatVersion": "2010-09-09", "Description": "Lago da NovaTech: Glue e Athena sobre o balde da ingestao (gerado por infra/gerar.py)",
            "Parameters": {"Balde": {"Type": "String", "Description": "Balde criado pelo projeto aws-salesforce-ingestion"},
                           "EmailDoAlarme": {"Type": "String"},
                           **{c: {"Type": "String", "Default": "sim", "AllowedValues": ["sim", "nao"]} for c in OPCIONAIS}},
            "Conditions": {c: {"Fn::Equals": [Ref(c), "sim"]} for c in OPCIONAIS}, "Resources": r}


if __name__ == "__main__":
    (AQUI / "template.yaml").write_text(yaml.safe_dump(template(), allow_unicode=True, sort_keys=False, width=200), encoding="utf-8", newline="\n")
