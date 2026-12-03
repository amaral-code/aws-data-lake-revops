-- Quantos dias um negócio fica em cada etapa, no mês de novembro? Só as versões que começaram e terminaram dentro do lago.
SELECT etapa, count(*) AS passagens, round(avg(date_diff('hour', valido_de, valido_ate)) / 24.0, 1) AS dias
FROM silver.oportunidade_versoes
WHERE valido_de >= TIMESTAMP '2026-11-01 03:00:00' AND valido_ate IS NOT NULL AND NOT apagada AND id_novatech IS NOT NULL
GROUP BY etapa
ORDER BY etapa
