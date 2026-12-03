-- Qual canal converte mais? O que veio por indicação não é comparável ao que foi comprado.
SELECT canal, leads, convertidos, round(taxa, 3) AS taxa
FROM gold.conversao_por_canal
ORDER BY taxa DESC
