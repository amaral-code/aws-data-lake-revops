-- A taxa de ganho melhorou? Cada trimestre de 2026.
SELECT date_trunc('quarter', mes) AS trimestre, sum(ganhos) AS ganhos, sum(perdidos) AS perdidos,
       round(CAST(sum(ganhos) AS double) / sum(ganhos + perdidos), 3) AS taxa, sum(valor_ganho) AS valor_ganho
FROM gold.fechamento_mensal
WHERE mes >= DATE '2026-01-01'
GROUP BY 1
ORDER BY 1
