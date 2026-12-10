# Data lake com S3, Glue e Athena · NovaTech

[![CI](https://github.com/amaral-code/aws-data-lake-revops/actions/workflows/ci.yml/badge.svg)](https://github.com/amaral-code/aws-data-lake-revops/actions/workflows/ci.yml) [![Release](https://github.com/amaral-code/aws-data-lake-revops/actions/workflows/release.yml/badge.svg)](https://github.com/amaral-code/aws-data-lake-revops/actions/workflows/release.yml)

[English below](#english)

Três camadas no S3 (bronze, silver e gold), dois jobs PySpark no Glue e consultas no Athena, sobre as cópias do Salesforce que o [projeto 05](https://github.com/amaral-code/aws-salesforce-ingestion) grava. Dados sintéticos, do [gerador](https://github.com/amaral-code/novatech-data-generator) (01); a NovaTech é fictícia. É o projeto 06 da série.

> **Metade funciona na AWS desde 03/12/2026.** Catálogo e Athena, sim. Os jobs do Glue e o Crawler, **não**: a AWS recusou a criação na minha conta nova (`Account is denied access`). As camadas consultadas foram geradas pelos mesmos jobs PySpark fora da AWS, e o CI os roda na imagem oficial do Glue 5.

## Como explicar em 1 minuto

1. **Problema:** a bronze guarda cada versão de cada registro, com repetição de propósito. Somar direto nela dá 334 linhas de negócio aberto e R$ 8,67 milhões; o certo é 94 negócios e R$ 2,29 milhões.
2. **Decisão:** três camadas no S3, PySpark no Glue 5 e Athena, com a silver guardando a história (`valido_de`, `valido_ate`) e não só o atual. Spark é exagero para 2 MB, e está escrito: ficou porque o mesmo código roda local, no CI e na AWS.
3. **Engenharia:** catálogo gerado do mesmo contrato que os jobs usam, quarentena com teto de 1% que para **antes** de gravar, grupo do Athena com teto de 100 MB, CloudFormation com jobs e Crawler opcionais, 36 testes e os jobs na imagem oficial do Glue no CI.
4. **Prova:** funil de 31 dias igual ao gerador; as 4 consultas no Athena de verdade iguais ao DuckDB; e, com a bronze real da org, 7 de 7 canais de conversão iguais ao gerador.
5. **O que deu errado:** com a bronze real, o job terminou com sucesso e publicou **0% de conversão em todos os canais**. A migração (03) carrega o lead convertido como oportunidade, e só ela guarda o canal. Agora o gold conta pela oportunidade e para se tudo der 0%.

## Onde ele entra

```mermaid
flowchart LR
    G["01 gerador"] --> M["03 migração"] --> ORG["Salesforce<br/>org dos projetos 02 a 04"]
    ORG -->|"todo dia às 3h"| I["05 ingestão<br/>Lambda"]
    I --> B[("S3 bronze<br/>cada versão")]
    B -->|"4h, Glue"| S[("silver<br/>atual e história")]
    S --> O[("gold<br/>3 tabelas")]
    B -. "linha ruim" .-> Q[("quarentena")]
    O --> A["Athena<br/>4 perguntas em SQL"]
```

## O que rodou e onde

| Peça | Ferramenta | Onde roda | Por quê |
| --- | --- | --- | --- |
| Transformação | PySpark 3.5, dois jobs (silver e gold) | local e CI (imagem oficial do Glue 5); na AWS, recusado | o mesmo código nos três lugares |
| Catálogo | Glue Data Catalog, tabelas declaradas | AWS us-east-2, desde 03/12 | tipo trocado falha, não vira texto |
| Consulta | Athena engine 3, grupo com teto de 100 MB | AWS us-east-2, desde 03/12 | consulta distraída não vira fatura |
| Bronze de investigação | Glue Crawler, semanal | só no template | cobra 10 minutos no mínimo |
| Agenda e aviso | gatilhos do Glue, EventBridge, SNS por e-mail | só no template | falha de job chega por e-mail |
| Infraestrutura | CloudFormation gerado do contrato, cfn-lint | git | tabela e job não divergem |
| Consultas locais | DuckDB, o mesmo SQL | local e CI | confere o SQL sem pagar Athena |
| Bronze real | ferramenta do 05 (`na_org --guardar`), só leitura | local, contra a org | testa o lago com o que a ingestão grava de verdade |

## Problema

A bronze guarda cada versão de cada registro, com repetição de propósito. Quem soma direto nela conta demais: são **334 linhas de negócio aberto, com R$ 8,67 milhões**, quando o certo é **94 negócios e R$ 2,29 milhões**.

## Solução

| Camada | O que tem |
| --- | --- |
| bronze | o que veio do Salesforce, sem mexer; ninguém apaga, nem o job |
| silver | versão atual e história de cada registro, com `valido_de` e `valido_ate` |
| quarentena | linha ruim, com o motivo; mais de 1% para o job antes de gravar |
| gold | funil por dia, fechamento por mês e conversão por canal |

As [decisões, as alternativas e os critérios](docs/decisoes.md) foram escritos antes do código; o [runbook](docs/runbook.md) diz o que fazer quando um job para. O [template](infra/template.yaml) sai do mesmo contrato que os jobs usam, então a tabela do catálogo não pode divergir do que é gravado.

## No ar

| | |
| --- | --- |
| Serviços da AWS | S3, Glue Data Catalog, Athena e CloudFormation |
| Região | us-east-2 |
| Estado em 03/12/2026 | as tabelas e as quatro consultas respondem no Athena; os jobs do Glue não estão ligados, e os dados só mudam se forem enviados de novo |
| Até quando | plano gratuito da AWS, que termina em junho de 2027 (antes, se o crédito acabar); depois a conta fecha, e os templates recriam tudo |

## Resultado

**1. O funil dos 31 dias bate.** De 31/10 a 30/11/2026, número e valor de negócios abertos por etapa são iguais aos calculados direto do gerador, sem passar pelo lago. Os quatro negócios de teste que eu criei e apaguei continuam nos dias em que existiram: apagar hoje não muda o passado.

| | Bronze | Versões (silver) | Atuais (silver) |
| --- | ---: | ---: | ---: |
| Oportunidades | 2.141 | 2.113 | 1.894 |
| Leads | 8.092 | 8.061 | 8.000 |

**2. No tamanho de hoje, particionar não economiza nada.** O Athena cobra no mínimo 10 MB por consulta. Valor por etapa num mês, em bytes calculados pelo rodapé do arquivo:

| Formato | Lido hoje | Lido com mil vezes mais linhas | US$ por mil consultas (hoje → mil vezes) |
| --- | ---: | ---: | --- |
| CSV | 282 KB | 290.683 KB | 0,048 → **1,354** |
| Parquet único | 8,4 KB | 10.719 KB | 0,048 → 0,050 |
| Parquet por mês | 0,3 KB | 285 KB | 0,048 → 0,048 |
| Parquet por dia | 2,9 KB | 286 KB | 0,048 → 0,048 |

Trocar CSV por Parquet é o que faz diferença. Por dia, seriam 1.008 arquivos e 50 vezes mais espaço hoje. Por isso silver e gold **não** são particionadas.

**3. O custo está no Glue, não na consulta.** Pela tabela de preço (US$ 0,44 por DPU-hora em us-east-1), dois jobs de um minuto por dia dão cerca de US$ 0,88 por mês: mais que 18 mil consultas dessas. O Crawler cobra no mínimo 10 minutos; diário, passaria dos jobs. Ficou semanal.

**4. Quatro perguntas em [SQL](sql).** Exemplos: indicação converte 32,9% dos leads e e-mail, 16,4%; a taxa de ganho foi de 43,2% no terceiro trimestre para 28,7% no quarto, que ainda não acabou.

**5. O Athena de verdade dá o mesmo resultado.** As quatro consultas, sem mudar uma vírgula, devolveram os mesmos valores do DuckDB (só a ordem de dois canais empatados mudou):

| Consulta | Bytes lidos | Tempo |
| --- | ---: | ---: |
| Pipeline por semana | 1.330 | 0,47 s |
| Taxa de ganho | 219 | 0,49 s |
| Canais | 344 | 0,57 s |
| Tempo na etapa | 39.805 | 0,61 s |

Todas muito abaixo dos 10 MB mínimos de cobrança, como a conta do item 2 previa.

**6. Com a bronze real, a conversão bate nos 7 canais.** Em 10/12/2026, a ferramenta do 05 leu a org (1.902 oportunidades e 6.376 leads) e gravou a bronze no mesmo formato da Lambda. Os mesmos jobs rodaram sobre ela:

| Canal | Antes do conserto | Depois | Gerador |
| --- | ---: | ---: | ---: |
| Indicação | 0% | 32,9% | 32,9% |
| Evento | 0% | 23,2% | 23,2% |
| Orgânico | 0% | 22,3% | 22,3% |
| LinkedIn Ads | 0% | 21,2% | 21,2% |
| Webinar | 0% | 21,2% | 21,2% |
| Google Ads | 0% | 17,6% | 17,6% |
| E-mail | 0% | 16,4% | 16,4% |

Pipeline aberto igual à org: 94 negócios e R$ 2.293.920. Quarentena: de 5 linhas para 0.

**7. Os testes pegam defeito.** Sete alterações propositais no código foram feitas uma a uma, e os testes falharam em todas. Um deles também achou um erro meu: na mesma sessão do Spark, a segunda execução lia dados velhos da memória.

## Falhas e achados

| O que aconteceu | Como apareceu | O que mudou |
| --- | --- | --- |
| Conversão de 0% em todos os canais, com o job terminando com sucesso | bronze real da org, 10/12 ([experimento](experimentos/bronze_real.py)) | o gold conta o novo negócio sem lead; 0% em tudo para o job (`ConversaoZerada`) |
| 5 negócios de teste apagados e sem valor na quarentena: a exclusão não chegava à silver | mesmo experimento | apagado sem valor é aceito; com mais de 1% de limpeza, o lago pararia |
| A segunda execução na mesma sessão do Spark lia a bronze antiga da memória | teste de rodar duas vezes | o cache é limpo no fim do job |
| Cópias ordenadas comprimiam tanto que a comparação de formato não dizia nada | primeira versão da tabela de custo | mil vezes mais linhas, com valor variando e ordem embaralhada |
| A AWS recusou criar jobs e Crawler na conta nova (`Account is denied access`) | implantação de 03/12 | parâmetros `ComJobs` e `ComCrawler`; só catálogo e Athena no ar |
| O Crawler diário seria a parte mais cara do lago | conta pela tabela de preço | semanal |

## Recomendações

1. **Nunca ligar o painel na bronze.** A diferença aqui é de quase quatro vezes.
2. **Adiar o particionamento** até uma consulta comum ler mais de 10 MB.
3. **Trocar o Glue por uma Lambda** se o volume continuar assim: o lago inteiro tem menos de 2 MB.

## Limites

- **Na comparação de formatos, os bytes são calculados**, e o preço é o da tabela pública, sem fatura. Medido no Athena, só o item 5. O volume mil vezes maior é fabricado.
- **A bronze é fabricada** no formato do 05, e o valor do negócio não muda com o tempo no gerador.
- **O lago não conhece o passado anterior à primeira carga** (01/11/2026): não dá para ver o funil de setembro.
- **O tempo na etapa** (consulta 4) só vê passagens que começaram e acabaram em novembro, então puxa para baixo.
- **Gravar por cima não é atômico:** quem consultar durante o job pode ver tabela vazia. Iceberg resolveria.
- O painel no QuickSight, opcional, não foi feito.
- **Jobs, Crawler, gatilhos e as permissões deles** nunca rodaram na AWS: só `cfn-lint`, testes de texto e a imagem oficial.
- **Na AWS, o balde é próprio, com a bronze fabricada**, para não misturar com a ingestão real do 05.
- **A bronze real foi lida da org pelo código do 05**, num S3 simulado, e não do balde da ingestão: em 10/12 a conta da AWS não estava acessível.
- **O catálogo no ar é de 03/12:** não tem as 3 colunas novas (canal da oportunidade e oportunidade do lead). O template novo não foi implantado.
- **O conserto supõe o caminho da migração (03):** lead convertido que não está no lago e oportunidade com canal. Se o CRM passar a converter pelo Salesforce, o lead aponta para a oportunidade e ela não conta duas vezes (há teste), mas lead convertido sem oportunidade fica de fora.

## CI/CD

| Workflow | Quando | O que faz |
| --- | --- | --- |
| CI | push e pull request | ruff, cfn-lint, 36 testes com Spark e os dois jobs na imagem oficial do Glue 5 |
| Release | tag `v*` | testa de novo e publica código, SQL e template; não implanta |
| Dependabot | todo mês | pull request de dependências, testado pelo CI |

## Como usar

Precisa de Java 17. No Windows, use o WSL.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
pytest -q
python -m fabrica.bronze saida                     # fabrica a bronze
python -m lago.job --ETAPA silver --RAIZ saida
python -m lago.job --ETAPA gold --RAIZ saida
python -m fabrica.consultar saida                  # as 4 perguntas
python -m fabrica.custos saida                     # a tabela de custo
# com a bronze real: no projeto 05, python -m ferramentas.na_org <alias> --guardar real
python experimentos/bronze_real.py real            # grava resultados/bronze_real.json
```

Para implantar (**gera custo**), depois do projeto 05, envie `lago.zip` e `lago/job.py` para `s3://<balde>/codigo/` e rode:

```bash
aws cloudformation deploy --template-file infra/template.yaml --stack-name novatech-lago --capabilities CAPABILITY_IAM --parameter-overrides Balde=<balde> EmailDoAlarme=<email>
```

Conta nova sem acesso ao Glue: acrescente `ComCrawler=nao ComJobs=nao`, e ficam só o catálogo e o Athena.

---

## English

A bronze/silver/gold data lake for NovaTech, a fictional B2B SaaS: two PySpark Glue jobs and Athena queries over the Salesforce copies from project 05. Project 06 of a series. **Half of it is live on AWS since 2026-12-03** (free plan, expected to last until June 2027): the catalog and Athena; AWS refused to create Glue jobs and the crawler in this new account, so the layers were produced by the same PySpark jobs outside AWS.

**One-minute pitch.** Bronze keeps every version, so summing it overcounts almost fourfold. Three S3 layers, PySpark on Glue 5, Athena; silver keeps history (`valid_from`/`valid_to`). Catalog generated from the same contract as the jobs, a 1% quarantine ceiling that stops before writing, a 100 MB per-query cap, 36 tests and the jobs run in the official Glue image in CI. Decisions with alternatives in `docs/decisoes.md`, incident steps in `docs/runbook.md`.

**Problem.** Bronze keeps every version with intended duplicates. Summing it directly shows 334 open-deal rows worth R$ 8.67M; the truth is 94 deals and R$ 2.29M.

**Result.** The daily pipeline matches the source generator on all 31 days, including test deals that existed and were later deleted. Re-running changes nothing. At today's size partitioning saves nothing, because Athena bills at least 10 MB per query; with 1,000x more (fabricated) rows, Parquet cuts CSV's cost from US$ 1.354 to about 0.05 per thousand queries. At list price Glue dominates: two one-minute daily jobs cost about US$ 0.88 a month. Seven deliberate code mutations were all caught. **Run on the real bronze from the org (2026-12-10), the job succeeded while publishing 0% conversion on all 7 channels:** the migration (project 03) loads converted leads as opportunities, and only the opportunity keeps the channel. Gold now counts new-business opportunities no lead points to, and refuses to publish if every channel is 0%; all 7 channels now match the generator (16.4% to 32.9%). The same run showed deleted test deals with no amount stuck in quarantine; they now pass. On real Athena the four queries returned the same values as DuckDB, reading 219 to 39,805 bytes. Format comparison bytes are computed from Parquet footers; overwrites are not atomic; history before the first load does not exist.

## Licença · License

MIT.
