# Runbook

O que fazer quando algo dá errado no lago. Os comandos supõem a pilha `novatech-lago` em us-east-2 e o balde em `<balde>`.

## Rotina

| Quando | O quê | Onde se vê |
| --- | --- | --- |
| 3h de Brasília | a ingestão (05) grava a bronze | `s3://<balde>/bronze/salesforce/<objeto>/data=AAAA-MM-DD/` |
| 4h (7h UTC) | job `novatech-silver` | Glue, Job runs |
| logo depois | job `novatech-gold`, se a silver deu certo | Glue, Job runs |
| segunda, 5h (8h UTC) | Crawler da bronze, só para investigar | Glue, Crawlers |

Falha, tempo esgotado ou erro em qualquer job manda e-mail pelo tópico `Avisos`.

## O job da silver parou com `LinhasRuins`

Mais de 1% das linhas de um objeto está ruim. **Nada foi gravado**, nem do outro objeto: o lago continua com o dia anterior.

1. Veja o motivo no log do job (`objeto: N de M linhas`).
2. Rode a separação local sobre a mesma bronze para ver as linhas:
   `python -m lago.job --ETAPA silver --RAIZ <pasta com a bronze copiada>` e leia `quarentena/<objeto>`.
3. Se for dado errado no CRM, corrija lá; a próxima ingestão traz a versão nova.
   Se for uma regra que não serve mais (como foi o apagado sem valor), mude a regra em `lago/silver.py` com um teste.
4. Não suba o teto de 1% para destravar um dia: ele é o que impede um erro grande de chegar ao painel.

## O job do gold parou com `ConversaoZerada`

Todos os canais teriam 0% de conversão. Isso aconteceu de verdade: a bronze real não traz o lead convertido.
Confira se a oportunidade da bronze ainda tem `LeadSource` e `Type`, e se a ingestão (05) não mudou a consulta.

## O painel mostra número velho

1. Glue, Job runs: a última execução foi hoje?
2. A bronze de hoje existe? `aws s3 ls s3://<balde>/bronze/salesforce/opportunity/ --recursive | tail -3`
3. Se a ingestão atrasou, rode de novo (o job é idempotente):
   `aws glue start-job-run --job-name novatech-silver --region us-east-2`; o gold roda depois sozinho.

## Consulta recusada no Athena

O grupo `novatech` corta consultas acima de 100 MB. Use o grupo de propósito; não mude o teto para uma consulta só.
Hoje as quatro consultas leem de 219 a 39.805 bytes.

## Mudou uma coluna

As tabelas saem de `lago/contrato.py`. Mude lá, rode `python infra/gerar.py` e os testes (`test_template_gravado_e_o_gerado`
falha se esquecer), e implante o template de novo. Coluna nova na bronze exige a mesma mudança no 05 antes.

## Desfazer

- Uma camada errada: rode os jobs de novo; silver e gold são refeitas inteiras a partir da bronze.
- A bronze nunca é apagada pelo lago. O balde não faz parte da pilha (é um parâmetro), então apagar a pilha não o apaga.
