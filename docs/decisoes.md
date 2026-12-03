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
