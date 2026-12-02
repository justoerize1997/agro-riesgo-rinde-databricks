# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 · Gold — Modelo analítico listo para negocio y para ML
# MAGIC
# MAGIC | Tabla | Grano | Para qué |
# MAGIC |---|---|---|
# MAGIC | `gold.dim_fenologia` | cultivo × ventana | Config como código: qué fechas importan para cada cultivo |
# MAGIC | `gold.clima_ventanas` | departamento × cultivo × campaña × ventana | Clima resumido por etapa del cultivo + anomalía vs. la normal 1991–2020 |
# MAGIC | `gold.rinde_panel` | departamento × cultivo × campaña | Producción, rinde, tendencia y pérdida de superficie (dashboards) |
# MAGIC | `gold.features_modelo` | departamento × cultivo × campaña | Tabla de entrenamiento/inferencia del modelo (incluye la campaña en curso) |
# MAGIC | `gold.precios_referencia` | cultivo | Precio USD/tn de referencia (lo cargás vos) |
# MAGIC
# MAGIC Gold se **recalcula completo** en cada corrida: son tablas chicas/medianas y así no hay estado que se desincronice.

# COMMAND ----------

dbutils.widgets.text("catalog", "agro")
dbutils.widgets.text("anio_base_ini", "1991")
dbutils.widgets.text("anio_base_fin", "2020")
dbutils.widgets.text("cultivos", "soja,maiz,trigo,girasol")

CATALOG = dbutils.widgets.get("catalog")
S, G = f"{CATALOG}.silver", f"{CATALOG}.gold"
BASE_INI, BASE_FIN = int(dbutils.widgets.get("anio_base_ini")), int(dbutils.widgets.get("anio_base_fin"))
CULTIVOS = [c.strip() for c in dbutils.widgets.get("cultivos").split(",") if c.strip()]

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {G}")

from datetime import date

from pyspark.sql import Window
from pyspark.sql import functions as F


def safe_div(num, den):
    return F.when(den.isNotNull() & (den != 0), num / den)


def guardar(df, tabla, comentario):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(tabla)
    spark.sql(f"COMMENT ON TABLE {tabla} IS '{comentario}'")
    print(f"✔ {tabla}: {spark.table(tabla).count()} filas")

# COMMAND ----------

# MAGIC %md ## 1 · Fenología (configuración como código)
# MAGIC Ventanas **aproximadas** para la región pampeana. `offset` = años a sumar al año de inicio de la campaña.
# MAGIC Es una simplificación consciente (no distingue maíz tardío ni soja de segunda): documentala como supuesto.

# COMMAND ----------

FENOLOGIA = [
    # cultivo, ventana, mes_ini, dia_ini, off_ini, mes_fin, dia_fin, off_fin, descripción
    ("soja",    "ciclo",   11,  1, 0,  4, 30, 1, "Siembra a cosecha (soja de primera)"),
    ("soja",    "critico",  1, 15, 1,  3, 15, 1, "Formación y llenado de granos (R3–R6)"),
    ("maiz",    "ciclo",    9, 15, 0,  3, 31, 1, "Siembra a madurez (maíz temprano)"),
    ("maiz",    "critico", 12,  1, 0,  1, 31, 1, "Floración (período crítico)"),
    ("trigo",   "ciclo",    5, 15, 0, 12, 15, 0, "Siembra a cosecha"),
    ("trigo",   "critico",  9, 15, 0, 10, 31, 0, "Espigazón y llenado"),
    ("girasol", "ciclo",    9,  1, 0,  2, 28, 1, "Siembra a cosecha"),
    ("girasol", "critico", 12,  1, 0,  1, 31, 1, "Floración y llenado"),
]
fen = spark.createDataFrame(
    FENOLOGIA,
    "cultivo STRING, ventana STRING, mes_ini INT, dia_ini INT, off_ini INT, mes_fin INT, dia_fin INT, off_fin INT, descripcion STRING",
).filter(F.col("cultivo").isin(CULTIVOS))
guardar(fen, f"{G}.dim_fenologia", "Ventanas fenológicas aproximadas por cultivo (región pampeana)")

# COMMAND ----------

# MAGIC %md ## 2 · Clima por ventana fenológica + anomalías
# MAGIC Las métricas son **tasas** (mm/día, % de días con calor) y no totales: así una ventana a medio transcurrir
# MAGIC (campaña en curso) es comparable con ventanas completas. `completitud` dice qué parte de la ventana ya tiene datos.

# COMMAND ----------

clima = spark.table(f"{S}.fct_clima_diario")
anio_min = clima.agg(F.year(F.min("fecha"))).first()[0]

ventanas = (
    fen.crossJoin(spark.range(anio_min, date.today().year + 1).select(F.col("id").cast("int").alias("anio_inicio")))
    .withColumn("fecha_ini", F.expr("make_date(anio_inicio + off_ini, mes_ini, dia_ini)"))
    .withColumn("fecha_fin", F.expr("make_date(anio_inicio + off_fin, mes_fin, dia_fin)"))
    .withColumn("dias_ventana", F.datediff("fecha_fin", "fecha_ini") + 1)
    .select("cultivo", "ventana", "anio_inicio", "fecha_ini", "fecha_fin", "dias_ventana",
            F.explode(F.sequence("fecha_ini", "fecha_fin")).alias("fecha"))
)

por_ventana = (
    ventanas.join(clima, "fecha")
    .groupBy("departamento_id", "cultivo", "ventana", "anio_inicio", "fecha_ini", "fecha_fin", "dias_ventana")
    .agg(
        F.count("prec_mm").alias("dias_con_dato"),
        F.avg("prec_mm").alias("prec_mm_dia"),
        F.sum("prec_mm").alias("prec_total_obs_mm"),
        F.avg("tmax_c").alias("tmax_media"),
        F.avg("tmin_c").alias("tmin_media"),
        F.avg((F.col("tmax_c") >= 35).cast("double")).alias("frac_dias_calor"),
        F.avg((F.col("prec_mm") < 1).cast("double")).alias("frac_dias_secos"),
        F.avg((F.col("tmin_c") <= 0).cast("double")).alias("frac_dias_helada"),
        F.avg("rad_mj_m2").alias("rad_media"),
        F.avg("humedad_suelo_raiz").alias("hum_suelo_media"),
    )
    .withColumn("completitud", F.col("dias_con_dato") / F.col("dias_ventana"))
)

# Normal climatológica por departamento × cultivo × ventana (solo ventanas completas del período base)
METRICAS = ["prec_mm_dia", "tmax_media", "frac_dias_calor", "frac_dias_secos", "hum_suelo_media"]
normal = (
    por_ventana.filter(F.col("anio_inicio").between(BASE_INI, BASE_FIN) & (F.col("completitud") >= 0.95))
    .groupBy("departamento_id", "cultivo", "ventana")
    .agg(*[F.avg(m).alias(f"{m}_normal") for m in METRICAS],
         *[F.stddev(m).alias(f"{m}_sd") for m in METRICAS])
)

clima_ventanas = (
    por_ventana.join(normal, ["departamento_id", "cultivo", "ventana"], "left")
    .withColumn("prec_anom_pct", safe_div(F.col("prec_mm_dia"), F.col("prec_mm_dia_normal")) - 1)
    .withColumn("prec_z", safe_div(F.col("prec_mm_dia") - F.col("prec_mm_dia_normal"), F.col("prec_mm_dia_sd")))
    .withColumn("tmax_anom_c", F.col("tmax_media") - F.col("tmax_media_normal"))
    .withColumn("calor_anom", F.col("frac_dias_calor") - F.col("frac_dias_calor_normal"))
    .withColumn("hum_suelo_anom", F.col("hum_suelo_media") - F.col("hum_suelo_media_normal"))
)
guardar(clima_ventanas, f"{G}.clima_ventanas",
        "Clima por departamento, cultivo, campaña y ventana fenológica, con anomalías vs normal")

# COMMAND ----------

# MAGIC %md ## 3 · Panel de rinde con tendencia tecnológica
# MAGIC El rinde sube año a año por genética y manejo. Para separar ese efecto del clima, la **tendencia** de cada
# MAGIC campaña es la **mediana** de las 5 campañas **anteriores** del mismo departamento (sin mirar el futuro → sin *leakage*).

# COMMAND ----------

dim = spark.table(f"{S}.dim_departamento").select(
    "departamento_id", "departamento_nombre", "provincia_id", "provincia_nombre", "lat", "lon")

prod = (
    spark.table(f"{S}.fct_produccion")
    .filter(F.col("cultivo").isin(CULTIVOS))
    .select("departamento_id", "cultivo", "anio_inicio", "campania", "sup_sembrada_ha",
            "sup_cosechada_ha", "produccion_tn", "rendimiento_kgxha")
)

# Todas las combinaciones a evaluar: las que tienen producción + las que tienen clima (incluye campaña en curso)
claves = (
    prod.select("departamento_id", "cultivo", "anio_inicio")
    .union(clima_ventanas.select("departamento_id", "cultivo", "anio_inicio"))
    .distinct()
)
hist = prod.select(
    "departamento_id", "cultivo",
    F.col("anio_inicio").alias("anio_h"),
    F.col("rendimiento_kgxha").alias("rinde_h"),
    F.col("sup_sembrada_ha").alias("sembrada_h"),
    F.col("sup_cosechada_ha").alias("cosechada_h"),
)
tendencia = (
    claves.join(hist, ["departamento_id", "cultivo"])
    .filter(F.col("anio_h").between(F.col("anio_inicio") - 5, F.col("anio_inicio") - 1))
    .groupBy("departamento_id", "cultivo", "anio_inicio")
    .agg(
        # MEDIANA (no promedio): un año de sequía dentro de la ventana no arrastra la tendencia 5 años
        F.percentile_approx(F.when(F.col("cosechada_h") > 0, F.col("rinde_h")), 0.5, 10000).alias("rinde_tendencia"),
        F.count(F.when(F.col("cosechada_h") > 0, F.col("rinde_h"))).alias("n_campanias_tendencia"),
        F.max_by("sembrada_h", "anio_h").alias("sup_sembrada_ultima_ha"),
    )
)

panel = (
    prod.join(tendencia, ["departamento_id", "cultivo", "anio_inicio"], "left")
    .join(dim, "departamento_id", "left")
    .withColumn("rinde_anom_pct", safe_div(F.col("rendimiento_kgxha"), F.col("rinde_tendencia")) - 1)
    .withColumn("pct_perdida_superficie", 1 - safe_div(F.col("sup_cosechada_ha"), F.col("sup_sembrada_ha")))
)
guardar(panel, f"{G}.rinde_panel",
        "Producción, rinde, tendencia (5 campañas previas) y pérdida de superficie por departamento y campaña")

# COMMAND ----------

# MAGIC %md ## 4 · Tabla de features para el modelo
# MAGIC Una fila por departamento × cultivo × campaña, con las métricas de cada ventana como columnas
# MAGIC (`ciclo_prec_mm_dia`, `critico_frac_dias_calor`, …). El target es `rendimiento_kgxha` (NULL en la campaña en curso).

# COMMAND ----------

FEATURES_VENTANA = METRICAS + ["frac_dias_helada", "rad_media", "prec_anom_pct", "prec_z",
                                "tmax_anom_c", "calor_anom", "hum_suelo_anom", "completitud"]
ancho = (
    clima_ventanas.groupBy("departamento_id", "cultivo", "anio_inicio")
    .pivot("ventana", ["ciclo", "critico"])
    .agg(*[F.first(m).alias(m) for m in FEATURES_VENTANA])
)

campania_txt = F.format_string("%d/%02d", F.col("anio_inicio"), (F.col("anio_inicio") + 1) % 100)
features = (
    ancho.join(tendencia, ["departamento_id", "cultivo", "anio_inicio"], "inner")
    .filter(F.col("n_campanias_tendencia") >= 3)  # solo deptos con historia en ese cultivo
    .join(prod.select("departamento_id", "cultivo", "anio_inicio", "sup_sembrada_ha",
                      "sup_cosechada_ha", "rendimiento_kgxha"),
          ["departamento_id", "cultivo", "anio_inicio"], "left")
    .join(dim.select("departamento_id", "lat", "lon"), "departamento_id", "left")
    .withColumn("campania", campania_txt)
)
guardar(features, f"{G}.features_modelo",
        "Features climáticas por ventana + tendencia de rinde; target rendimiento_kgxha")

# COMMAND ----------

# MAGIC %md ## 5 · Precios de referencia (input manual)
# MAGIC ```sql
# MAGIC INSERT INTO agro.gold.precios_referencia VALUES ('soja', <precio_usd_tn>, 'Pizarra BCR / tipo de cambio BCRA', current_date());
# MAGIC ```

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {G}.precios_referencia (
  cultivo STRING, precio_usd_tn DOUBLE, fuente STRING, fecha DATE
) COMMENT 'Precio de referencia por cultivo en USD/tn (carga manual)'
""")
display(spark.table(f"{G}.precios_referencia"))