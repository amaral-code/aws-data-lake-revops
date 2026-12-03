# Data lake com S3, Glue e Athena · NovaTech

[![CI](https://github.com/amaral-code/aws-data-lake-revops/actions/workflows/ci.yml/badge.svg)](https://github.com/amaral-code/aws-data-lake-revops/actions/workflows/ci.yml) [![Release](https://github.com/amaral-code/aws-data-lake-revops/actions/workflows/release.yml/badge.svg)](https://github.com/amaral-code/aws-data-lake-revops/actions/workflows/release.yml)

[English below](#english)

Três camadas no S3 (bronze, silver e gold), dois jobs PySpark no Glue e consultas no Athena, sobre as cópias do Salesforce que o [projeto 05](https://github.com/amaral-code/aws-salesforce-ingestion) grava. Dados sintéticos, do [gerador](https://github.com/amaral-code/novatech-data-generator) (01); a NovaTech é fictícia. É o projeto 06 da série.

> **Nunca rodou na AWS de verdade.** O CI roda os jobs na imagem oficial do Glue 5, e o SQL do Athena é traduzido e roda no DuckDB.

## Problema

A bronze guarda cada versão de cada registro, com repetição de propósito. Quem soma direto nela conta demais: são **334 linhas de negócio aberto, com R$ 8,67 milhões**, quando o certo é **94 negócios e R$ 2,29 milhões**.

## Solução

| Camada | O que tem |
| --- | --- |
| bronze | o que veio do Salesforce, sem mexer; ninguém apaga, nem o job |
| silver | versão atual e história de cada registro, com `valido_de` e `valido_ate` |
| quarentena | linha ruim, com o motivo; mais de 1% para o job antes de gravar |
| gold | funil por dia, fechamento por mês e conversão por canal |

As [decisões e os critérios](docs/decisoes.md) foram escritos antes do código. O [template](infra/template.yaml) sai do mesmo contrato que os jobs usam, então a tabela do catálogo não pode divergir do que é gravado.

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

**5. Os testes pegam defeito.** Sete alterações propositais no código foram feitas uma a uma, e os testes falharam em todas. Um deles também achou um erro meu: na mesma sessão do Spark, a segunda execução lia dados velhos da memória.

## Recomendações

1. **Nunca ligar o painel na bronze.** A diferença aqui é de quase quatro vezes.
2. **Adiar o particionamento** até uma consulta comum ler mais de 10 MB.
3. **Trocar o Glue por uma Lambda** se o volume continuar assim: o lago inteiro tem menos de 2 MB.

## Limites

- **Bytes calculados, não medidos**, e preço da tabela pública, sem fatura. O volume mil vezes maior é fabricado.
- **A bronze é fabricada** no formato do 05, e o valor do negócio não muda com o tempo no gerador.
- **O lago não conhece o passado anterior à primeira carga** (01/11/2026): não dá para ver o funil de setembro.
- **O tempo na etapa** (consulta 4) só vê passagens que começaram e acabaram em novembro, então puxa para baixo.
- **Gravar por cima não é atômico:** quem consultar durante o job pode ver tabela vazia. Iceberg resolveria.
- **DuckDB não é Athena:** a tradução pode esconder diferença de dialeto. O painel no QuickSight, opcional, não foi feito.
- **Crawler, gatilhos e permissões** só passaram pelo `cfn-lint` e por testes de texto.

## CI/CD

| Workflow | Quando | O que faz |
| --- | --- | --- |
| CI | push e pull request | ruff, cfn-lint, 33 testes com Spark e os dois jobs na imagem oficial do Glue 5 |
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
```

Para implantar (**gera custo**), depois do projeto 05, envie `lago.zip` e `lago/job.py` para `s3://<balde>/codigo/` e rode:

```bash
aws cloudformation deploy --template-file infra/template.yaml --stack-name novatech-lago --capabilities CAPABILITY_IAM --parameter-overrides Balde=<balde> EmailDoAlarme=<email>
```

---

## English

A bronze/silver/gold data lake for NovaTech, a fictional B2B SaaS: two PySpark Glue jobs and Athena queries over the Salesforce copies from project 05. Project 06 of a series. **Never run on real AWS:** CI runs the jobs on the official Glue 5 image; Athena SQL is transpiled to DuckDB.

**Problem.** Bronze keeps every version with intended duplicates. Summing it directly shows 334 open-deal rows worth R$ 8.67M; the truth is 94 deals and R$ 2.29M.

**Result.** The daily pipeline matches the source generator on all 31 days, including test deals that existed and were later deleted. Re-running changes nothing. At today's size partitioning saves nothing, because Athena bills at least 10 MB per query; with 1,000x more (fabricated) rows, Parquet cuts CSV's cost from US$ 1.354 to about 0.05 per thousand queries. At list price Glue dominates: two one-minute daily jobs cost about US$ 0.88 a month. Seven deliberate code mutations were all caught. Bytes are computed from Parquet footers, not measured; overwrites are not atomic; history before the first load does not exist.

## Licença · License

MIT.
