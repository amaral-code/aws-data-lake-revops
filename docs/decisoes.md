# Decisões e critérios

Escritos antes do código.

| Decisão | Motivo |
| --- | --- |
| A bronze é lida com esquema fixo, não com o que o Crawler adivinhar | tipo trocado tem de falhar, não virar texto em silêncio |
| O Crawler só cataloga a bronze, para consulta de investigação | silver e gold têm tabela declarada no template |
| Silver guarda todas as versões, com `valido_de` e `valido_ate`, e uma tabela da versão atual | sem isso, "como estava o funil em 10 de novembro?" não tem resposta |
| Mesma versão lida mais de uma vez: fica a da extração mais nova | a ingestão (05) repete linhas de propósito |
| Apagado fica nas versões e sai da atual | o passado não muda porque alguém apagou hoje |
| Linha ruim vai para a quarentena, com motivo; mais de 1% de linhas ruins para o job **antes** de gravar | um erro pequeno não para o dia, um grande não passa |
| Dia é o de Brasília | negócio fechado às 22h é de hoje, não de amanhã |
| Grupo do Athena com teto de bytes por consulta | consulta distraída não vira fatura |

## Alternativas e custo

| Pergunta | Escolhido | Alternativas | O que custou a escolha |
| --- | --- | --- | --- |
| Onde transformar | Glue 5 com PySpark | Lambda com DuckDB; Athena CTAS; EMR Serverless; dbt no Athena | Spark para menos de 2 MB é exagero: pela tabela, o Glue é a parte mais cara do lago. Ficou porque o mesmo código roda local, no CI (imagem oficial) e na AWS, e aguenta crescer sem reescrever. A Lambda é a primeira troca se o volume continuar assim |
| Formato da tabela | Parquet, gravado por cima | Iceberg; Delta; Hudi | Gravar por cima não é atômico: quem consultar no meio pode ver tabela vazia. Iceberg resolveria, com mais uma peça para manter; com dois jobs de um minuto por dia, a janela é pequena |
| Catálogo | tabelas declaradas no template, saídas do contrato | Crawler em tudo | O Crawler adivinha tipo e cobra 10 minutos no mínimo. Declarado, tipo trocado falha no job, e não vira texto em silêncio |
| História | versões com `valido_de` e `valido_ate` (SCD 2) na silver | só a versão atual; snapshot diário inteiro | Ocupa mais que só o atual, mas responde "como estava o funil no dia X" sem guardar o lago inteiro por dia |
| Linha ruim | quarentena com motivo; mais de 1% para tudo | descartar; parar na primeira | Um teto fixo precisa de exceção para o que é normal: o apagado sem valor caiu nele (desvio 4) |
| Particionar | não particionar silver e gold | por mês; por dia | Medido no item 2 do README: hoje não economiza nada, e por dia seriam 1.008 arquivos |
| Agenda | Glue às 7h UTC (4h de Brasília), uma hora depois da ingestão | evento do S3 a cada arquivo | Se a ingestão atrasar mais de uma hora, o lago roda com a bronze de ontem; o job é idempotente e o dia seguinte corrige |

## Como sei que deu certo

1. **Funil diário:** para cada um dos 31 dias (31/10 a 30/11/2026), o número e o valor de negócios abertos por etapa no gold
   é igual ao calculado direto do gerador, que não passa pelo lago.
2. **Rodar duas vezes** dá o mesmo resultado.
3. **Custo:** bytes lidos por consulta em quatro formatos de arquivo, no tamanho de hoje e com 200 vezes mais linhas.
   O preço do Athena é US$ 5 por TB, com mínimo de 10 MB por consulta.
   Os bytes são calculados pelo rodapé do Parquet; não são medidos no Athena.

## O que é montado

A bronze daqui é fabricada: 31 cargas no formato do projeto 05, a partir do gerador (01), com três cargas repetidas e
negócios de teste apagados no meio. O valor do negócio não muda com o tempo no gerador, então só a etapa tem história.

## Desvios

1. **Custo:** o plano era 200 vezes, com cópias das linhas. Cópias ordenadas comprimiam tanto que o resultado não queria dizer nada.
   Passou a ser mil vezes, com o valor variando e a ordem embaralhada.
2. **Cache:** um teste achou que rodar duas vezes na mesma sessão do Spark lia a bronze antiga da memória. Corrigido.
3. **Crawler:** era diário. Pela tabela de preço, seria a parte mais cara do lago, e só serve para investigar a bronze. Virou semanal.
4. **Bronze real (10/12/2026):** até aqui o lago só tinha rodado com a bronze fabricada, que usa os valores do gerador.
   Com a bronze de verdade (a mesma consulta e o mesmo Parquet da ingestão do 05), o job terminou com sucesso e a
   conversão por canal saiu **0% nos 7 canais**. A migração (03) carrega o lead convertido como conta e oportunidade,
   e só a oportunidade guarda o canal. O gold passou a contar o novo negócio com canal que nenhum lead aponta, e 0% em
   todos os canais agora para o job. Resultado: 7 de 7 canais iguais ao gerador, de 16,4% a 32,9%.
   O mesmo teste mostrou 5 negócios de teste apagados e sem valor na quarentena: a exclusão não chegava à silver, e uma
   limpeza de mais de 1% de registros pararia o lago. Apagado sem valor passou a ser aceito.
