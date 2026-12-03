-- Quanto há em negociação, por etapa, no fim de cada semana? (Athena)
SELECT dia, etapa, negocios, valor
FROM gold.pipeline_diario
WHERE day_of_week(dia) = 7 OR dia = DATE '2026-11-30'
ORDER BY dia, etapa
