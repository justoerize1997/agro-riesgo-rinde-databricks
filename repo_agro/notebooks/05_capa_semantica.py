# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 05 · Capa semántica — Metric Views + documentación + gobierno
# MAGIC
# MAGIC La capa semántica define **una sola vez** cómo se calcula cada KPI (por ejemplo, el rinde ponderado:
# MAGIC no es el promedio de rindes, es producción ÷ superficie cosechada). Dashboards, Genie y SQL consumen lo mismo.
# MAGIC
# MAGIC | Metric view | Fuente | Preguntas que responde |
# MAGIC |---|---|---|
# MAGIC | `gold.mv_produccion` | `gold.rinde_panel` | ¿Cuánto se produjo? ¿Cuál fue el rinde por provincia y campaña? ¿Cuánta superficie se perdió? |
# MAGIC | `gold.mv_riesgo` | `gold.riesgo_departamento` | ¿Cuántos departamentos están en riesgo alto? ¿Cuánta producción se pierde? |
# MAGIC | `gold.mv_desempeno_modelo` | `gold.backtest_rinde` | ¿Qué tan bien predice el modelo? ¿Anticipó la sequía? |
# MAGIC
# MAGIC Requiere Databricks Runtime **17.2+** o SQL warehouse / serverless actualizado (YAML de metric views versión 1.1).

# COMMAND ----------

dbutils.widgets.text("catalog", "agro")
CATALOG = dbutils.widgets.get("catalog")
G = f"{CATALOG}.gold"

# COMMAND ----------

# MAGIC %md ## 1 · Documentación de tablas y columnas (alimenta Catalog Explorer y Genie)

# COMMAND ----------

COMENTARIOS = {
    f"{G}.rinde_panel": {
        "sup_sembrada_ha": "Superficie sembrada en hectáreas (MAGyP)",
        "sup_cosechada_ha": "Superficie cosechada en hectáreas (MAGyP)",
        "produccion_tn": "Producción en toneladas (MAGyP)",
        "rendimiento_kgxha": "Rinde en kg por hectárea cosechada",
        "rinde_tendencia": "Promedio de rinde de las 5 campañas anteriores del mismo departamento",
        "rinde_anom_pct": "Desvío del rinde vs. su tendencia (−0.30 = 30% por debajo)",
        "pct_perdida_superficie": "1 − cosechada/sembrada: proporción de superficie que no se cosechó",
        "anio_inicio": "Año de inicio de la campaña (2022 = campaña 2022/23)",
    },
    f"{G}.riesgo_departamento": {
        "nivel_riesgo": "ALTO: caída esperada ≥25% vs tendencia; MEDIO: 10–25%; BAJO: <10%",
        "confianza": "Qué parte del período crítico ya se observó: ALTA ≥80%, MEDIA ≥30%, BAJA <30%",
        "perdida_est_tn": "Toneladas que se dejarían de producir vs. la tendencia",
        "perdida_est_usd": "perdida_est_tn × precio de referencia (gold.precios_referencia)",
        "critico_prec_anom_pct": "Lluvia en el período crítico vs. la normal 1991–2020",
    },
}
for tabla, cols in COMENTARIOS.items():
    for col, txt in cols.items():
        spark.sql(f"ALTER TABLE {tabla} ALTER COLUMN {col} COMMENT '{txt}'")
    spark.sql(f"ALTER TABLE {tabla} SET TAGS ('capa' = 'gold', 'dominio' = 'agro', 'fuente' = 'MAGyP+NASA POWER')")
print("✔ comentarios y tags aplicados")

# COMMAND ----------

# MAGIC %md ## 2 · Metric views

# COMMAND ----------

MV_PRODUCCION = f"""
version: 1.1
comment: "Producción agrícola por departamento y campaña (MAGyP). Rinde siempre ponderado por superficie."
source: {G}.rinde_panel
dimensions:
  - name: cultivo
    expr: cultivo
    comment: "soja, maiz, trigo, girasol"
    synonyms: ["grano", "cultivo agrícola"]
  - name: campania
    expr: campania
    comment: "Campaña agrícola, p. ej. 2022/23"
    synonyms: ["campaña", "cosecha"]
  - name: anio_inicio
    expr: anio_inicio
  - name: provincia
    expr: provincia_nombre
  - name: departamento
    expr: departamento_nombre
    synonyms: ["partido"]
measures:
  - name: produccion_tn
    expr: SUM(produccion_tn)
    comment: "Producción total en toneladas"
    synonyms: ["producción", "toneladas"]
  - name: sup_sembrada_ha
    expr: SUM(sup_sembrada_ha)
    synonyms: ["hectáreas sembradas", "área sembrada"]
  - name: sup_cosechada_ha
    expr: SUM(sup_cosechada_ha)
  - name: rinde_kgxha
    expr: try_divide(MEASURE(produccion_tn) * 1000, MEASURE(sup_cosechada_ha))
    comment: "Rinde ponderado = producción / superficie cosechada"
    synonyms: ["rinde", "rendimiento", "kilos por hectárea"]
  - name: pct_superficie_perdida
    expr: 1 - try_divide(MEASURE(sup_cosechada_ha), MEASURE(sup_sembrada_ha))
    comment: "Proporción de la superficie sembrada que no se cosechó"
  - name: departamentos
    expr: COUNT(DISTINCT departamento_id)
"""

MV_RIESGO = f"""
version: 1.1
comment: "Riesgo de rinde por departamento para la campaña en evaluación (modelo champion)."
source: {G}.riesgo_departamento
dimensions:
  - name: cultivo
    expr: cultivo
  - name: campania
    expr: campania
  - name: provincia
    expr: provincia_nombre
  - name: departamento
    expr: departamento_nombre
  - name: nivel_riesgo
    expr: nivel_riesgo
    synonyms: ["riesgo", "semáforo"]
  - name: confianza
    expr: confianza
measures:
  - name: deptos_riesgo_alto
    expr: COUNT(1) FILTER (WHERE nivel_riesgo = 'ALTO')
    synonyms: ["departamentos en riesgo"]
  - name: produccion_est_tn
    expr: SUM(produccion_est_tn)
  - name: perdida_est_tn
    expr: SUM(perdida_est_tn)
    synonyms: ["pérdida", "toneladas perdidas"]
  - name: perdida_est_usd
    expr: SUM(perdida_est_usd)
  - name: rinde_estimado_kgxha
    expr: try_divide(SUM(rinde_pred_kgxha * sup_ref_ha), SUM(sup_ref_ha))
    comment: "Rinde estimado ponderado por superficie"
  - name: caida_vs_tendencia_pct
    expr: try_divide(SUM(rinde_pred_kgxha * sup_ref_ha), SUM(rinde_tendencia * sup_ref_ha)) - 1
"""

MV_MODELO = f"""
version: 1.1
comment: "Desempeño del modelo de rinde en campañas que NO vio al entrenar (backtest sin leakage)."
source: {G}.backtest_rinde
dimensions:
  - name: cultivo
    expr: cultivo
  - name: campania
    expr: campania
  - name: entrenado_hasta
    expr: entrenado_hasta
measures:
  - name: mae_kgxha
    expr: AVG(ABS(rinde_pred_kgxha - rinde_real_kgxha))
    comment: "Error absoluto medio en kg/ha"
  - name: mae_tendencia_kgxha
    expr: AVG(ABS(rinde_tendencia - rinde_real_kgxha))
    comment: "Error del baseline (usar solo la tendencia)"
  - name: rinde_real_kgxha
    expr: try_divide(SUM(rinde_real_kgxha * sup_cosechada_ha), SUM(sup_cosechada_ha))
  - name: rinde_predicho_kgxha
    expr: try_divide(SUM(rinde_pred_kgxha * sup_cosechada_ha), SUM(sup_cosechada_ha))
  - name: rinde_tendencia_kgxha
    expr: try_divide(SUM(rinde_tendencia * sup_cosechada_ha), SUM(sup_cosechada_ha))
"""

for nombre, yaml in [("mv_produccion", MV_PRODUCCION), ("mv_riesgo", MV_RIESGO), ("mv_desempeno_modelo", MV_MODELO)]:
    spark.sql(f"CREATE OR REPLACE VIEW {G}.{nombre} WITH METRICS LANGUAGE YAML AS $$\n{yaml}\n$$")
    print(f"✔ {G}.{nombre}")

# COMMAND ----------

# MAGIC %md ## 3 · Cómo se consultan
# MAGIC Las medidas se piden con `MEASURE()`; las dimensiones se agrupan normal.

# COMMAND ----------

display(spark.sql(f"""
SELECT campania, provincia,
       MEASURE(produccion_tn)          AS produccion_tn,
       MEASURE(rinde_kgxha)            AS rinde_kgxha,
       MEASURE(pct_superficie_perdida) AS pct_superficie_perdida
FROM {G}.mv_produccion
WHERE cultivo = 'soja' AND anio_inicio BETWEEN 2019 AND 2023
GROUP BY ALL
ORDER BY campania, produccion_tn DESC
"""))

# COMMAND ----------

display(spark.sql(f"""
SELECT cultivo, campania, provincia,
       MEASURE(deptos_riesgo_alto) AS deptos_riesgo_alto,
       MEASURE(perdida_est_tn)     AS perdida_est_tn,
       MEASURE(caida_vs_tendencia_pct) AS caida_vs_tendencia_pct
FROM {G}.mv_riesgo
GROUP BY ALL
ORDER BY perdida_est_tn DESC
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Permisos (ejemplo de gobierno)
# MAGIC Los consumidores de negocio solo ven la capa semántica, no Bronze/Silver:
# MAGIC ```sql
# MAGIC GRANT USE CATALOG ON CATALOG agro TO `analistas_riesgo`;
# MAGIC GRANT USE SCHEMA  ON SCHEMA  agro.gold TO `analistas_riesgo`;
# MAGIC GRANT SELECT ON VIEW agro.gold.mv_produccion TO `analistas_riesgo`;
# MAGIC GRANT SELECT ON VIEW agro.gold.mv_riesgo     TO `analistas_riesgo`;
# MAGIC ```
# MAGIC
# MAGIC ## 5 · Próximos consumidores
# MAGIC - **AI/BI Dashboard**: mapa de departamentos coloreado por `nivel_riesgo`, evolución de `rinde_kgxha` por campaña, modelo vs. real.
# MAGIC - **Genie space** sobre las tres metric views, con instrucciones como: *"campaña 2022/23 = anio_inicio 2022"*,
# MAGIC   *"rinde siempre ponderado, usar la medida rinde_kgxha"*.