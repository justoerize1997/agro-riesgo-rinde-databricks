-- Vistas de consumo para Power BI (capa de reporte sobre Gold y la capa semántica)
-- Power BI no lee metric views directamente: estas vistas materializan MEASURE() con la granularidad que necesita cada hoja.
-- Ejecutar en el SQL Editor de Databricks.

-- Hoja 1 · Riesgo por departamento (pronóstico pre-cosecha)
CREATE OR REPLACE VIEW agro.gold.rpt_riesgo_departamentos AS
SELECT departamento_nombre                       AS departamento,
       provincia_nombre                          AS provincia,
       lat, lon, cultivo, campania, nivel_riesgo, confianza,
       round(delta_vs_tendencia_pct * 100, 1)    AS caida_vs_tendencia_pct,
       round(rinde_pred_kgxha)                   AS rinde_estimado_kgxha,
       round(rinde_tendencia)                    AS rinde_tendencia_kgxha,
       round(perdida_est_tn)                     AS perdida_est_tn
FROM agro.gold.riesgo_departamento;

-- Hoja 2 · Producción histórica (desde la metric view mv_produccion)
CREATE OR REPLACE VIEW agro.gold.rpt_produccion_historica AS
SELECT cultivo, anio_inicio, campania, provincia,
       MEASURE(produccion_tn)          AS produccion_tn,
       MEASURE(rinde_kgxha)            AS rinde_kgxha,
       MEASURE(pct_superficie_perdida) AS superficie_perdida_pct
FROM agro.gold.mv_produccion
WHERE cultivo IN ('soja', 'maiz') AND anio_inicio >= 1990
GROUP BY ALL;

-- Hoja 3 · Desempeño del modelo por campaña (backtest)
CREATE OR REPLACE VIEW agro.gold.rpt_desempeno_modelo AS
SELECT cultivo, campania,
       MEASURE(rinde_real_kgxha)      AS rinde_real,
       MEASURE(rinde_predicho_kgxha)  AS rinde_modelo,
       MEASURE(rinde_tendencia_kgxha) AS rinde_tendencia,
       MEASURE(mae_kgxha)             AS error_modelo,
       MEASURE(mae_tendencia_kgxha)   AS error_tendencia
FROM agro.gold.mv_desempeno_modelo
GROUP BY ALL;

-- Hoja 3 · Resumen del período de test (MAE ponderado por superficie, por cultivo)
CREATE OR REPLACE VIEW agro.gold.rpt_desempeno_resumen AS
SELECT cultivo,
       MEASURE(mae_kgxha)           AS error_modelo,
       MEASURE(mae_tendencia_kgxha) AS error_tendencia
FROM agro.gold.mv_desempeno_modelo
GROUP BY ALL;

-- Permisos de lectura para el grupo de analistas
GRANT SELECT ON TABLE agro.gold.rpt_riesgo_departamentos TO `agro_analistas`;
GRANT SELECT ON TABLE agro.gold.rpt_produccion_historica TO `agro_analistas`;
GRANT SELECT ON TABLE agro.gold.rpt_desempeno_modelo     TO `agro_analistas`;
GRANT SELECT ON TABLE agro.gold.rpt_desempeno_resumen    TO `agro_analistas`;
