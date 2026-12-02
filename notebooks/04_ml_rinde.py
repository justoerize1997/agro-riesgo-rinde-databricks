# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04 · ML — Modelo de rinde por departamento (MLflow + Unity Catalog)
# MAGIC
# MAGIC - Parámetro `target`: **absoluto** (kg/ha) o **relativo** (anomalía vs. la tendencia). Se eligió comparando ambos en el backtest.
# MAGIC - **modo = train**: entrena un modelo por cultivo, lo evalúa con validación **temporal** (incluye la sequía 2022/23),
# MAGIC   lo compara contra un baseline ingenuo (la tendencia), lo re-entrena con todo y lo registra en UC con alias `champion`.
# MAGIC - **modo = score**: carga `champion`, predice y escribe `gold.rinde_estimado` y `gold.riesgo_departamento`.

# COMMAND ----------

# MAGIC %pip install -q "mlflow>=2.16" scikit-learn

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("catalog", "agro")
dbutils.widgets.dropdown("modo", "score", ["train", "score"])
dbutils.widgets.text("cultivos", "soja,maiz")
dbutils.widgets.text("anio_test_desde", "2019")
# absoluto = predice kg/ha · relativo = predice la anomalía vs. la tendencia (ver comparación en la guía)
dbutils.widgets.dropdown("target", "absoluto", ["absoluto", "relativo"])   # campañas desde este año quedan afuera del entrenamiento de evaluación

CATALOG = dbutils.widgets.get("catalog")
MODO = dbutils.widgets.get("modo")
CULTIVOS = [c.strip() for c in dbutils.widgets.get("cultivos").split(",") if c.strip()]
ANIO_TEST = int(dbutils.widgets.get("anio_test_desde"))
TARGET = dbutils.widgets.get("target")
G = f"{CATALOG}.gold"

import mlflow
import numpy as np
import pandas as pd
from mlflow import MlflowClient
from mlflow.models import infer_signature
from pyspark.sql import functions as F
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.metrics import mean_absolute_error

mlflow.set_registry_uri("databricks-uc")
client = MlflowClient()

features_df = spark.table(f"{G}.features_modelo")
FEATURES = sorted(c for c in features_df.columns
                  if c.startswith(("ciclo_", "critico_")) and not c.endswith("_completitud")) \
           + ["rinde_tendencia", "lat", "lon"]
print(f"{len(FEATURES)} features:", FEATURES)


def nombre_modelo(cultivo):
    return f"{CATALOG}.gold.modelo_rinde_{cultivo}"


# TARGET RELATIVO: el modelo aprende cuánto se aparta el rinde de su tendencia (−0.30 = 30% abajo).
# La suba tecnológica la explica la tendencia; el modelo solo aprende el efecto del clima.
# (Con el rinde absoluto, los árboles no pueden extrapolar por encima de lo que vieron → sesgo pesimista.)
def a_target(df):
    if TARGET == "absoluto":
        return df["rendimiento_kgxha"]
    return df["rendimiento_kgxha"] / df["rinde_tendencia"] - 1


def a_rinde(df, prediccion):
    if TARGET == "absoluto":
        return prediccion
    return df["rinde_tendencia"].to_numpy() * (1 + prediccion)


def nuevo_modelo():
    # HistGradientBoosting tolera NaN (ventanas sin datos) y no necesita escalar variables
    return HistGradientBoostingRegressor(max_iter=500, learning_rate=0.05, max_leaf_nodes=31,
                                         l2_regularization=1.0, early_stopping=False, random_state=42)

# COMMAND ----------

# MAGIC %md ## Entrenamiento

# COMMAND ----------

if MODO == "train":
    user = spark.sql("SELECT current_user()").first()[0]
    mlflow.set_experiment(f"/Users/{user}/agro_modelo_rinde")

    for cultivo in CULTIVOS:
        pdf = (
            features_df.filter(
                (F.col("cultivo") == cultivo)
                & F.col("rendimiento_kgxha").isNotNull()
                & (F.col("sup_cosechada_ha") > 0)
                & (F.col("rinde_tendencia") > 0)
                & (F.col("ciclo_completitud") >= 0.9)
            ).toPandas()
        )
        if pdf.empty:
            print(f"⚠ {cultivo}: sin datos de entrenamiento")
            continue

        train, test = pdf[pdf.anio_inicio < ANIO_TEST], pdf[pdf.anio_inicio >= ANIO_TEST]
        if train.empty or test.empty:
            print(f"⚠ {cultivo}: train={len(train)} test={len(test)}; ajustá anio_test_desde")
            continue
        X_tr, y_tr = train[FEATURES].astype(float), a_target(train)
        X_te, y_te = test[FEATURES].astype(float), test["rendimiento_kgxha"]

        with mlflow.start_run(run_name=f"rinde_{cultivo}") as run:
            mlflow.log_params({"cultivo": cultivo, "target": TARGET,
                               "anio_test_desde": ANIO_TEST, "n_train": len(train),
                               "n_test": len(test), "n_features": len(FEATURES)})

            # 1) Evaluación honesta: entrenar con el pasado, medir en campañas que el modelo nunca vio
            modelo = nuevo_modelo().fit(X_tr, y_tr)
            pred = a_rinde(test, modelo.predict(X_te))   # de anomalía a kg/ha
            mae = mean_absolute_error(y_te, pred)
            mae_base = mean_absolute_error(y_te, test["rinde_tendencia"])
            mlflow.log_metrics({
                "mae_kgxha": mae,
                "mae_baseline_tendencia_kgxha": mae_base,
                "skill_vs_baseline": 1 - mae / mae_base,       # >0 = el clima aporta información
                "mape": float(np.mean(np.abs(pred - y_te) / y_te)),
            })

            # Error por campaña, ponderado por superficie (¿anticipó la sequía 2022/23?)
            test = test.assign(pred=pred)

            # Backtest honesto: predicciones de un modelo que NUNCA vio estas campañas → gold.backtest_rinde
            bt = (spark.createDataFrame(
                    test[["departamento_id", "cultivo", "anio_inicio", "campania", "rendimiento_kgxha",
                          "pred", "rinde_tendencia", "sup_cosechada_ha"]]
                    .rename(columns={"rendimiento_kgxha": "rinde_real_kgxha", "pred": "rinde_pred_kgxha"}))
                  .withColumn("entrenado_hasta", F.lit(ANIO_TEST - 1))
                  .withColumn("run_id", F.lit(run.info.run_id))
                  .withColumn("evaluado_at", F.current_timestamp()))
            tabla_bt = f"{G}.backtest_rinde"
            if spark.catalog.tableExists(tabla_bt):
                bt.write.mode("overwrite").option("replaceWhere", f"cultivo = '{cultivo}'").saveAsTable(tabla_bt)
            else:
                bt.write.saveAsTable(tabla_bt)
            por_campania = (
                test.groupby("anio_inicio")
                .apply(lambda d: pd.Series({
                    "real_ponderado": np.average(d.rendimiento_kgxha, weights=d.sup_cosechada_ha),
                    "pred_ponderado": np.average(d.pred, weights=d.sup_cosechada_ha),
                    "tendencia_ponderada": np.average(d.rinde_tendencia, weights=d.sup_cosechada_ha),
                    "deptos": len(d),
                }))
                .reset_index()
            )
            mlflow.log_text(por_campania.to_csv(index=False), "evaluacion_por_campania.csv")
            display(por_campania)
            if (por_campania.anio_inicio == 2022).any():
                r = por_campania[por_campania.anio_inicio == 2022].iloc[0]
                mlflow.log_metric("sequia_2022_error_pct", r.pred_ponderado / r.real_ponderado - 1)

            # 2) Modelo final: re-entrenar con TODA la historia y registrarlo
            final = nuevo_modelo().fit(pdf[FEATURES].astype(float), a_target(pdf))
            firma = infer_signature(pdf[FEATURES].astype(float).head(50), final.predict(pdf[FEATURES].astype(float).head(50)))
            mlflow.sklearn.log_model(
                final, artifact_path="model", signature=firma,
                input_example=pdf[FEATURES].astype(float).head(3),
                registered_model_name=nombre_modelo(cultivo),
            )

        version = max(int(v.version) for v in client.search_model_versions(f"name='{nombre_modelo(cultivo)}'"))
        client.set_registered_model_alias(nombre_modelo(cultivo), "champion", version)
        print(f"✔ {cultivo}: MAE {mae:,.0f} kg/ha vs baseline {mae_base:,.0f} → v{version} = champion")

# COMMAND ----------

# MAGIC %md ## Scoring → `gold.rinde_estimado`
# MAGIC Se predicen **solo campañas sin dato oficial**. El modelo `champion` se entrenó con toda la historia:
# MAGIC si predijera años con dato real, estaría "adivinando" algo que ya vio (*data leakage*).
# MAGIC La comparación modelo vs. realidad sale de `gold.backtest_rinde`, que genera el modo `train`.

# COMMAND ----------

if MODO == "score":
    resultados = []
    for cultivo in CULTIVOS:
        try:
            modelo = mlflow.sklearn.load_model(f"models:/{nombre_modelo(cultivo)}@champion")
            version = client.get_model_version_by_alias(nombre_modelo(cultivo), "champion").version
        except Exception as e:
            print(f"⚠ {cultivo}: no hay modelo champion ({e}). Corré primero modo=train.")
            continue

        pdf = (
            features_df.filter(
                (F.col("cultivo") == cultivo)
                & (F.col("ciclo_completitud") > 0)
                & F.col("rendimiento_kgxha").isNull()
            ).toPandas()
        )
        if pdf.empty:
            continue
        pdf = pdf[pdf["rinde_tendencia"] > 0]
        pdf["rinde_pred_kgxha"] = a_rinde(pdf, modelo.predict(pdf[FEATURES].astype(float)))
        pdf["modelo_version"] = str(version)
        resultados.append(pdf)
        print(f"✔ {cultivo}: {len(pdf)} predicciones con v{version}")

    if resultados:
        out = pd.concat(resultados, ignore_index=True)
        out["sup_ref_ha"] = out["sup_sembrada_ha"].fillna(out["sup_sembrada_ultima_ha"])
        cols = ["departamento_id", "cultivo", "anio_inicio", "campania", "rinde_pred_kgxha", "rinde_tendencia",
                "rendimiento_kgxha", "sup_ref_ha", "ciclo_completitud", "critico_completitud",
                "critico_prec_anom_pct", "critico_frac_dias_calor", "modelo_version"]
        est = (
            spark.createDataFrame(out[cols])
            .withColumnRenamed("rendimiento_kgxha", "rinde_real_kgxha")
            .withColumn("delta_vs_tendencia_pct",
                        F.when(F.col("rinde_tendencia") > 0, F.col("rinde_pred_kgxha") / F.col("rinde_tendencia") - 1))
            .withColumn("produccion_est_tn", F.col("rinde_pred_kgxha") * F.col("sup_ref_ha") / 1000)
            .withColumn("scored_at", F.current_timestamp())
        )
        est.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{G}.rinde_estimado")
        spark.sql(f"COMMENT ON TABLE {G}.rinde_estimado IS 'Predicción de rinde por departamento (modelo champion)'")

# COMMAND ----------

# MAGIC %md ## Riesgo por departamento → `gold.riesgo_departamento`
# MAGIC Para cada cultivo se toma la campaña **posterior a la última con dato oficial del MAGyP** que ya tenga al menos la mitad del
# MAGIC período crítico observado (si no hay ninguna, la más reciente). Semáforo según la caída esperada vs. tendencia.

# COMMAND ----------

if MODO == "score" and spark.catalog.tableExists(f"{G}.rinde_estimado"):
    spark.sql(f"""
    CREATE OR REPLACE TABLE {G}.riesgo_departamento
    COMMENT 'Semáforo de riesgo de rinde por departamento para la campaña en evaluación'
    AS
    WITH ultima_oficial AS (
      -- última campaña con rinde oficial del MAGyP, por cultivo
      SELECT cultivo, max(anio_inicio) AS ultima
      FROM {CATALOG}.silver.fct_produccion
      WHERE rendimiento_kgxha IS NOT NULL
      GROUP BY cultivo
    ),
    pendientes AS (
      -- solo campañas POSTERIORES a la última oficial (no huecos viejos de algún departamento)
      SELECT e.* FROM {G}.rinde_estimado e
      JOIN ultima_oficial u USING (cultivo)
      WHERE e.anio_inicio > u.ultima
    ),
    campania_objetivo AS (
      SELECT cultivo,
             coalesce(max(CASE WHEN critico_completitud >= 0.5 THEN anio_inicio END), max(anio_inicio)) AS anio_inicio
      FROM pendientes GROUP BY cultivo
    ),
    precios AS (
      SELECT cultivo, max_by(precio_usd_tn, fecha) AS precio_usd_tn FROM {G}.precios_referencia GROUP BY cultivo
    )
    SELECT
      e.departamento_id, d.departamento_nombre, d.provincia_nombre, d.lat, d.lon,
      e.cultivo, e.campania, e.anio_inicio,
      e.rinde_pred_kgxha, e.rinde_tendencia, e.delta_vs_tendencia_pct,
      e.sup_ref_ha, e.produccion_est_tn,
      greatest((e.rinde_tendencia - e.rinde_pred_kgxha) * e.sup_ref_ha / 1000, 0) AS perdida_est_tn,
      greatest((e.rinde_tendencia - e.rinde_pred_kgxha) * e.sup_ref_ha / 1000, 0) * p.precio_usd_tn AS perdida_est_usd,
      e.critico_prec_anom_pct, e.critico_frac_dias_calor,
      CASE WHEN e.delta_vs_tendencia_pct <= -0.25 THEN 'ALTO'
           WHEN e.delta_vs_tendencia_pct <= -0.10 THEN 'MEDIO'
           ELSE 'BAJO' END AS nivel_riesgo,
      CASE WHEN e.critico_completitud >= 0.8 THEN 'ALTA'
           WHEN e.critico_completitud >= 0.3 THEN 'MEDIA'
           ELSE 'BAJA' END AS confianza,
      e.ciclo_completitud, e.critico_completitud, e.modelo_version, e.scored_at
    FROM pendientes e
    JOIN campania_objetivo c USING (cultivo, anio_inicio)
    LEFT JOIN {CATALOG}.silver.dim_departamento d USING (departamento_id)
    LEFT JOIN precios p USING (cultivo)
    """)
    display(spark.sql(f"""
      SELECT cultivo, campania, nivel_riesgo, count(*) AS deptos, round(sum(perdida_est_tn)) AS perdida_est_tn
      FROM {G}.riesgo_departamento GROUP BY ALL ORDER BY cultivo, nivel_riesgo
    """))