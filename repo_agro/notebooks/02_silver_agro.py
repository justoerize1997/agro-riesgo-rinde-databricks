# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02 · Silver — Limpieza y calidad
# MAGIC
# MAGIC | Tabla | Grano (una fila por…) | Clave | Carga |
# MAGIC |---|---|---|---|
# MAGIC | `silver.dim_departamento` | departamento | `departamento_id` (INDEC, 5 dígitos) | MERGE (SCD1) desde el último snapshot de Georef |
# MAGIC | `silver.fct_produccion` | cultivo × campaña × departamento | `cultivo, anio_inicio, departamento_id` | Recalculo completo desde Bronze + MERGE (solo actualiza lo que cambió) |
# MAGIC | `silver.fct_clima_diario` | departamento × día | `departamento_id, fecha` | Streaming incremental (`availableNow`) + `foreachBatch` + MERGE |
# MAGIC | `silver.cuarentena_produccion` | fila rechazada | — | Filas que no pasan reglas críticas, con el motivo |
# MAGIC | `silver.departamentos_sin_match` | depto. del MAGyP sin equivalente en Georef | — | Para completar el mapeo manual |
# MAGIC | `silver.map_departamento_manual` | mapeo manual | — | La llenás vos (una vez) |
# MAGIC | `silver.dq_log` | regla × corrida | — | Bitácora de calidad de datos |
# MAGIC
# MAGIC **Principios:** idempotente (se puede re-correr), sin pérdidas silenciosas (todo lo rechazado queda en cuarentena),
# MAGIC y Change Data Feed activado en las tablas de hechos para auditar revisiones (las últimas campañas del MAGyP son provisorias).

# COMMAND ----------

dbutils.widgets.text("catalog", "agro")
dbutils.widgets.text("nasa_params", "PRECTOTCORR,T2M_MAX,T2M_MIN,ALLSKY_SFC_SW_DWN,RH2M,GWETROOT")

CATALOG     = dbutils.widgets.get("catalog")
B, S        = f"{CATALOG}.bronze", f"{CATALOG}.silver"
CHECKPOINTS = f"/Volumes/{CATALOG}/bronze/checkpoints"
NASA_PARAMS = [p.strip() for p in dbutils.widgets.get("nasa_params").split(",") if p.strip()]

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {S}")

# COMMAND ----------

# MAGIC %md ## 0 · Utilidades compartidas

# COMMAND ----------

from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

RUN_TS = datetime.now(timezone.utc)

# --- Normalización de nombres (para matchear departamentos entre fuentes) ---------------------
ACENTOS, SIN_ACENTOS = "áéíóúüñÁÉÍÓÚÜÑàèìòùÀÈÌÒÙ", "aeiouunAEIOUUNaeiouAEIOU"
ABREVIATURAS = {
    "gral": "general", "pte": "presidente", "cnel": "coronel", "tte": "teniente",
    "dr": "doctor", "ing": "ingeniero", "sgto": "sargento", "cmte": "comandante",
    "pdo": "", "dpto": "", "depto": "", "partido": "", "departamento": "",
}


def norm_nombre(col):
    c = F.lower(F.translate(F.trim(col.cast("string")), ACENTOS, SIN_ACENTOS))
    c = F.regexp_replace(c, r"[^a-z0-9 ]", " ")
    for abrev, completo in ABREVIATURAS.items():
        c = F.regexp_replace(c, rf"\b{abrev}\b", completo)
    return F.trim(F.regexp_replace(c, r"\s+", " "))


# --- Parseo numérico seguro (no falla con ANSI mode activado) ----------------------------------
def to_num(col):
    """Convierte '1.234', '1.234,5', '12,5', '1234' o basura a DOUBLE (o NULL). Nunca lanza error."""
    s = F.regexp_replace(F.trim(col.cast("string")), r"[^0-9,.\-]", "")
    s = (
        F.when(s.rlike(r"^-?\d{1,3}(\.\d{3})+(,\d+)?$"), F.regexp_replace(F.regexp_replace(s, r"\.", ""), ",", "."))
        .when(s.rlike(r"^-?\d+,\d+$"), F.regexp_replace(s, ",", "."))
        .otherwise(F.regexp_replace(s, ",", ""))
    )
    return F.when(s.rlike(r"^-?\d+(\.\d+)?$"), s.cast("double"))


def safe_div(num, den):
    return F.when(den.isNotNull() & (den != 0), num / den)


# --- Calidad de datos ----------------------------------------------------------------------------
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {S}.dq_log (
  run_ts TIMESTAMP, tabla STRING, regla STRING, severidad STRING,
  filas_fallidas BIGINT, filas_totales BIGINT
) COMMENT 'Bitácora de reglas de calidad por corrida'
""")


def aplicar_reglas(sess, df: DataFrame, tabla: str, reglas: list) -> DataFrame:
    """
    sess: la SparkSession a usar (dentro de foreachBatch hay que pasar batch_df.sparkSession, no el `spark` global).
    reglas = [(nombre, condición_SQL_que_debe_cumplirse, severidad)], severidad: 'cuarentena' | 'advertencia'.
    Una condición que da NULL se considera cumplida (los nulos se validan con reglas explícitas).
    Agrega la columna dq_fallas (array con los nombres de las reglas que fallaron) y registra conteos en dq_log.
    """
    fallas = F.array(*[F.when(~F.coalesce(F.expr(cond), F.lit(True)), F.lit(n)) for n, cond, _ in reglas])
    df = df.withColumn("dq_fallas", F.filter(fallas, lambda x: x.isNotNull()))

    conteos = df.select(
        F.count(F.lit(1)).alias("_total"),
        *[F.sum(F.array_contains("dq_fallas", n).cast("int")).alias(n) for n, _, _ in reglas],
    ).first()
    filas = [(RUN_TS, tabla, n, sev, int(conteos[n] or 0), int(conteos["_total"])) for n, _, sev in reglas]
    sess.createDataFrame(filas, f"run_ts TIMESTAMP, tabla STRING, regla STRING, severidad STRING, "
                                 f"filas_fallidas BIGINT, filas_totales BIGINT").write.mode("append").saveAsTable(f"{S}.dq_log")
    for n, _, sev in reglas:
        if conteos[n]:
            print(f"  [{sev}] {tabla} · {n}: {conteos[n]} de {conteos['_total']} filas")
    return df


def upsert(df: DataFrame, tabla: str, keys: list, cluster_by: list | None = None):
    """MERGE idempotente: inserta nuevas, actualiza SOLO si cambió algún valor (así el CDF refleja cambios reales)."""
    if not spark.catalog.tableExists(tabla):
        df.write.format("delta").saveAsTable(tabla)
        spark.sql(f"ALTER TABLE {tabla} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
        if cluster_by:  # Liquid Clustering
            spark.sql(f"ALTER TABLE {tabla} CLUSTER BY ({', '.join(cluster_by)})")
        print(f"  creada {tabla}")
        return
    valores = [c for c in df.columns if c not in keys and not c.startswith("_")]
    cambio = " OR ".join(f"NOT (t.`{c}` <=> s.`{c}`)" for c in valores) or "false"
    (
        DeltaTable.forName(spark, tabla).alias("t")
        .merge(df.alias("s"), " AND ".join(f"t.`{k}` <=> s.`{k}`" for k in keys))
        .whenMatchedUpdateAll(condition=cambio)
        .whenNotMatchedInsertAll()
        .execute()
    )
    m = spark.sql(f"DESCRIBE HISTORY {tabla} LIMIT 1").select("operationMetrics").first()[0]
    print(f"  {tabla}: +{m.get('numTargetRowsInserted')} nuevas, ~{m.get('numTargetRowsUpdated')} actualizadas")

# COMMAND ----------

# MAGIC %md ## 1 · `dim_departamento` (Georef, último snapshot)

# COMMAND ----------

georef = spark.table(f"{B}.georef_departamentos_raw")
ultimo = georef.agg(F.max("snapshot_date")).first()[0]
print("Snapshot Georef:", ultimo)

dim = (
    georef.filter(F.col("snapshot_date") == ultimo)
    .select(
        F.col("id").cast("string").alias("departamento_id"),
        F.col("nombre").alias("departamento_nombre"),
        F.col("provincia.id").cast("string").alias("provincia_id"),
        F.col("provincia.nombre").alias("provincia_nombre"),
        F.col("centroide.lat").cast("double").alias("lat"),
        F.col("centroide.lon").cast("double").alias("lon"),
    )
    .withColumn("departamento_norm", norm_nombre(F.col("departamento_nombre")))
    .withColumn("provincia_norm", norm_nombre(F.col("provincia_nombre")))
    .withColumn("_updated_at", F.lit(RUN_TS))
    .dropDuplicates(["departamento_id"])
)
upsert(dim, f"{S}.dim_departamento", ["departamento_id"])

# COMMAND ----------

# MAGIC %md ## 2 · `fct_produccion` (MAGyP)
# MAGIC
# MAGIC ### 2.1 Mapeo de columnas
# MAGIC Bronze trae los nombres normalizados pero **distintos según la versión del CSV**. Acá se elige el primer
# MAGIC candidato que exista. Si tu archivo usa otro nombre, agregalo a la lista correspondiente.

# COMMAND ----------

raw = spark.table(f"{B}.magyp_estimaciones_raw")
print("Columnas en Bronze:", raw.columns)

CANDIDATOS = {
    "cultivo":          ["cultivo"],
    "campania":         ["campania", "campana", "campa_a"],
    "anio":             ["anio", "ano", "a_o"],
    "provincia":        ["provincia", "provincia_nombre"],
    "provincia_id":     ["provincia_id", "idprovincia", "id_provincia"],
    "departamento":     ["departamento", "departamento_nombre", "municipio_nombre", "partido"],
    "departamento_id":  ["departamento_id", "iddepartamento", "id_departamento", "municipio_id"],
    "sup_sembrada":     ["superficie_sembrada_ha", "sup_sembrada_ha", "superficie_sembrada", "sup_sembrada"],
    "sup_cosechada":    ["superficie_cosechada_ha", "sup_cosechada_ha", "superficie_cosechada", "sup_cosechada"],
    "produccion":       ["produccion_tm", "produccion_tn", "produccion_t", "produccion"],
    "rendimiento":      ["rendimiento_kgxha", "rendimiento_kg_ha", "rendimiento", "rinde"],
}
ELEGIDA = {k: next((c for c in v if c in raw.columns), None) for k, v in CANDIDATOS.items()}
print("Mapeo elegido:", ELEGIDA)

faltan = [k for k in ["cultivo", "produccion"] if ELEGIDA[k] is None]
if not (ELEGIDA["campania"] or ELEGIDA["anio"]):
    faltan.append("campania/anio")
if not (ELEGIDA["departamento_id"] or ELEGIDA["departamento"]):
    faltan.append("departamento/departamento_id")
if faltan:
    raise ValueError(f"No encuentro columnas obligatorias {faltan}. Agregá el nombre real a CANDIDATOS.")


def col(k):
    return F.col(ELEGIDA[k]) if ELEGIDA[k] else F.lit(None).cast("string")

# COMMAND ----------

# MAGIC %md ### 2.2 Estandarización

# COMMAND ----------

anio_txt = F.regexp_extract(F.coalesce(col("campania").cast("string"), col("anio").cast("string")), r"(\d{4})", 1)
cultivo_origen = norm_nombre(col("cultivo"))

base = (
    raw
    .withColumn("cultivo_origen", cultivo_origen)
    .withColumn(
        "cultivo",
        F.when(cultivo_origen.rlike(r"^soja( total)?$"), "soja")
        .when(cultivo_origen.rlike(r"^soja 1"), "soja_1ra")
        .when(cultivo_origen.rlike(r"^soja 2"), "soja_2da")
        .when(cultivo_origen.rlike(r"^maiz"), "maiz")
        .when(cultivo_origen.rlike(r"^trigo( total| pan)?$"), "trigo")
        .when(cultivo_origen.rlike(r"^girasol"), "girasol")
        .otherwise(F.regexp_replace(cultivo_origen, " ", "_")),
    )
    .withColumn("anio_inicio", F.when(anio_txt != "", anio_txt.cast("int")))
    .withColumn(
        "campania",
        F.when(F.col("anio_inicio").isNotNull(),
               F.format_string("%d/%02d", F.col("anio_inicio"), (F.col("anio_inicio") + 1) % 100)),
    )
    .withColumn("provincia_origen", col("provincia").cast("string"))
    .withColumn("departamento_origen", col("departamento").cast("string"))
    .withColumn("prov_norm_origen", norm_nombre(col("provincia")))
    .withColumn("dep_norm_origen", norm_nombre(col("departamento")))
    .withColumn("prov_id_raw", F.regexp_replace(col("provincia_id").cast("string"), r"\D", ""))
    .withColumn("dep_id_raw", F.regexp_replace(col("departamento_id").cast("string"), r"\D", ""))
    .withColumn("sup_sembrada_ha", to_num(col("sup_sembrada")))
    .withColumn("sup_cosechada_ha", to_num(col("sup_cosechada")))
    .withColumn("produccion_tn", to_num(col("produccion")))
    .withColumn("rendimiento_kgxha", to_num(col("rendimiento")))
    # Código INDEC de 5 dígitos: si viene completo (>=4 dígitos) se completa con ceros; si viene solo el del depto, se arma con la provincia
    .withColumn(
        "dep_id_candidato",
        F.when(F.length("dep_id_raw") >= 4, F.lpad("dep_id_raw", 5, "0"))
        .when((F.length("dep_id_raw") > 0) & (F.length("prov_id_raw") > 0),
              F.concat(F.lpad("prov_id_raw", 2, "0"), F.lpad("dep_id_raw", 3, "0"))),
    )
    .withColumn("prov_id_candidato", F.when(F.length("prov_id_raw") > 0, F.lpad("prov_id_raw", 2, "0")))
)

# Si la misma fila de origen viene en varios archivos (descargas de distintos semestres), queda la más reciente
clave_origen = ["cultivo", "anio_inicio", "prov_norm_origen", "dep_norm_origen", "dep_id_candidato"]
w = Window.partitionBy(*clave_origen).orderBy(F.col("_loaded_at").desc())
base = base.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")

# COMMAND ----------

# MAGIC %md ### 2.3 Conformidad: mapear cada departamento del MAGyP al código de Georef

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {S}.map_departamento_manual (
  provincia_origen_norm STRING, departamento_origen_norm STRING, departamento_id STRING, nota STRING
) COMMENT 'Mapeo manual MAGyP → Georef para los casos que no matchean solos'
""")

dim_t = spark.table(f"{S}.dim_departamento")
manual = spark.table(f"{S}.map_departamento_manual").select(
    F.col("provincia_origen_norm").alias("prov_norm_origen"),
    F.col("departamento_origen_norm").alias("dep_norm_origen"),
    F.col("departamento_id").alias("id_manual"),
).dropDuplicates(["prov_norm_origen", "dep_norm_origen"])
por_codigo = dim_t.select(F.col("departamento_id").alias("id_codigo"))
por_nombre = dim_t.select(
    F.col("departamento_id").alias("id_nombre"),
    F.col("departamento_norm").alias("_dn"),
    F.col("provincia_norm").alias("_pn"),
    F.col("provincia_id").alias("_pid"),
)

m = (
    base.join(F.broadcast(manual), ["prov_norm_origen", "dep_norm_origen"], "left")
    .join(F.broadcast(por_codigo), F.col("dep_id_candidato") == F.col("id_codigo"), "left")
    .join(
        F.broadcast(por_nombre),
        (F.col("dep_norm_origen") == F.col("_dn"))
        & ((F.col("prov_norm_origen") == F.col("_pn")) | (F.col("prov_id_candidato") == F.col("_pid"))),
        "left",
    )
    .withColumn("departamento_id", F.coalesce("id_manual", "id_codigo", "id_nombre"))
    .withColumn(
        "match_metodo",
        F.when(F.col("id_manual").isNotNull(), "manual")
        .when(F.col("id_codigo").isNotNull(), "codigo")
        .when(F.col("id_nombre").isNotNull(), "nombre"),
    )
    .drop("_dn", "_pn", "_pid")
)
w = Window.partitionBy(*clave_origen).orderBy(F.col("id_manual").isNull(), F.col("id_codigo").isNull())
m = m.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")

(
    m.filter(F.col("departamento_id").isNull())
    .groupBy("provincia_origen", "departamento_origen", "prov_norm_origen", "dep_norm_origen", "dep_id_candidato")
    .agg(F.count(F.lit(1)).alias("filas"), F.min("anio_inicio").alias("desde"), F.max("anio_inicio").alias("hasta"))
    .withColumn("_detectado", F.lit(RUN_TS))
    .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{S}.departamentos_sin_match")
)
display(m.groupBy("match_metodo").count())

# COMMAND ----------

# MAGIC %md ### 2.4 Reglas de calidad → cuarentena o advertencia

# COMMAND ----------

anio_actual = datetime.now().year
REGLAS_PRODUCCION = [
    ("departamento_con_match",      "departamento_id IS NOT NULL",                        "cuarentena"),
    ("campania_valida",             f"anio_inicio BETWEEN 1960 AND {anio_actual}",       "cuarentena"),
    ("cultivo_informado",           "cultivo IS NOT NULL AND cultivo <> ''",              "cuarentena"),
    ("valores_no_negativos",        "coalesce(sup_sembrada_ha,0) >= 0 AND coalesce(sup_cosechada_ha,0) >= 0 "
                                    "AND coalesce(produccion_tn,0) >= 0",                 "cuarentena"),
    ("rinde_plausible",             "rendimiento_kgxha BETWEEN 0 AND 20000",              "cuarentena"),
    ("cosechada_le_sembrada",       "sup_cosechada_ha <= sup_sembrada_ha * 1.05",         "advertencia"),
    ("produccion_con_superficie",   "NOT (produccion_tn > 0 AND coalesce(sup_cosechada_ha,0) = 0)", "advertencia"),
]

checked = aplicar_reglas(spark, m, "silver.fct_produccion", REGLAS_PRODUCCION)
criticas = [n for n, _, sev in REGLAS_PRODUCCION if sev == "cuarentena"]
es_cuarentena = F.exists("dq_fallas", lambda x: x.isin(criticas))

(
    checked.filter(es_cuarentena)
    .select("cultivo_origen", "campania", "provincia_origen", "departamento_origen", "dep_id_candidato",
            "sup_sembrada_ha", "sup_cosechada_ha", "produccion_tn", "rendimiento_kgxha", "dq_fallas", "_source_file")
    .withColumn("_run_ts", F.lit(RUN_TS))
    .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{S}.cuarentena_produccion")
)

# COMMAND ----------

# MAGIC %md ### 2.5 Agregar al grano final y MERGE
# MAGIC Si dos departamentos de origen caen en el mismo código (p. ej. partidos que se dividieron), se suman.

# COMMAND ----------

validas = checked.filter(~es_cuarentena)

fct = (
    validas.groupBy("cultivo", "anio_inicio", "campania", "departamento_id")
    .agg(
        F.sum("sup_sembrada_ha").alias("sup_sembrada_ha"),
        F.sum("sup_cosechada_ha").alias("sup_cosechada_ha"),
        F.sum("produccion_tn").alias("produccion_tn"),
        F.first("rendimiento_kgxha", ignorenulls=True).alias("_rinde_informado"),
        F.count(F.lit(1)).alias("_filas_origen"),
        F.first("match_metodo").alias("match_metodo"),
        F.array_distinct(F.flatten(F.collect_list("dq_fallas"))).alias("dq_advertencias"),
    )
    # Rinde = producción / cosechada. Se usa el informado salvo que se hayan sumado varias filas de origen.
    .withColumn("rinde_calc", safe_div(F.col("produccion_tn") * 1000, F.col("sup_cosechada_ha")))
    .withColumn(
        "rendimiento_kgxha",
        F.when(F.col("_filas_origen") == 1, F.coalesce("_rinde_informado", "rinde_calc")).otherwise(F.col("rinde_calc")),
    )
    .withColumn("rendimiento_calculado", (F.col("_filas_origen") > 1) | F.col("_rinde_informado").isNull())
    .drop("rinde_calc", "_rinde_informado", "_filas_origen")
    .withColumn("_updated_at", F.lit(RUN_TS))
)
upsert(fct, f"{S}.fct_produccion", ["cultivo", "anio_inicio", "departamento_id"], cluster_by=["cultivo", "anio_inicio"])

# COMMAND ----------

# MAGIC %md ## 3 · `fct_clima_diario` (NASA POWER) — incremental con `foreachBatch`
# MAGIC Lee **solo lo nuevo** de `bronze.nasa_power_raw` (Delta como fuente de streaming), parsea el JSON con fechas
# MAGIC como claves a `MAP`, lo pasa a filas, pivotea a una columna por variable, valida rangos y hace MERGE.

# COMMAND ----------

PARAM_A_COLUMNA = {
    "PRECTOTCORR": "prec_mm",
    "T2M_MAX": "tmax_c",
    "T2M_MIN": "tmin_c",
    "ALLSKY_SFC_SW_DWN": "rad_mj_m2",
    "RH2M": "hr_pct",
    "GWETROOT": "humedad_suelo_raiz",
}
PARAMS = [p for p in PARAM_A_COLUMNA if p in NASA_PARAMS]
RANGOS = {  # valores fuera de rango físico → NULL (y se registra en dq_log)
    "prec_mm": (0, 500), "tmax_c": (-30, 55), "tmin_c": (-40, 45),
    "rad_mj_m2": (0, 45), "hr_pct": (0, 100), "humedad_suelo_raiz": (0, 1),
}
POWER_SCHEMA = "header STRUCT<fill_value: DOUBLE>, properties STRUCT<parameter: MAP<STRING, MAP<STRING, DOUBLE>>>"
CLIMA = f"{S}.fct_clima_diario"

columnas_sql = ",\n  ".join(f"{PARAM_A_COLUMNA[p]} DOUBLE" for p in PARAMS)
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CLIMA} (
  departamento_id STRING,
  fecha DATE,
  {columnas_sql},
  _updated_at TIMESTAMP
)
CLUSTER BY (departamento_id, fecha)
TBLPROPERTIES (delta.enableChangeDataFeed = true)
COMMENT 'Clima diario por departamento (centroide), NASA POWER comunidad AG'
""")


def procesar_clima(batch_df: DataFrame, batch_id: int):
    # Con Spark Connect (serverless / shared) la función corre del lado del servidor:
    # se usa la sesión del batch y NO el `spark` global.
    sess = batch_df.sparkSession
    largo = (
        batch_df.withColumn("j", F.from_json("raw_json", POWER_SCHEMA))
        .select("departamento_id", "_loaded_at", F.col("j.header.fill_value").alias("fill"),
                F.explode("j.properties.parameter").alias("parametro", "serie"))
        .filter(F.col("parametro").isin(PARAMS))
        .select("departamento_id", "_loaded_at", "fill", "parametro", F.explode("serie").alias("fecha_txt", "valor"))
        .withColumn("valor", F.when(F.col("valor") == F.col("fill"), None).otherwise(F.col("valor")))
        .withColumn("fecha", F.to_date("fecha_txt", "yyyyMMdd"))
        # Si el mismo día llegó en dos archivos, gana el más nuevo
        .groupBy("departamento_id", "fecha", "parametro")
        .agg(F.max_by("valor", "_loaded_at").alias("valor"))
    )
    ancho = largo.groupBy("departamento_id", "fecha").pivot("parametro", PARAMS).agg(F.first("valor"))
    for p in PARAMS:
        ancho = ancho.withColumnRenamed(p, PARAM_A_COLUMNA[p])

    reglas = [(f"rango_{c}", f"{c} BETWEEN {lo} AND {hi}", "advertencia")
              for c, (lo, hi) in RANGOS.items() if c in ancho.columns]
    reglas.append(("tmin_le_tmax", "tmin_c <= tmax_c + 0.5", "advertencia"))
    ancho = aplicar_reglas(sess, ancho, "silver.fct_clima_diario", reglas)
    for c, (lo, hi) in RANGOS.items():
        if c in ancho.columns:
            ancho = ancho.withColumn(c, F.when(F.col(c).between(lo, hi), F.col(c)))

    final = ancho.drop("dq_fallas").withColumn("_updated_at", F.current_timestamp())
    (
        DeltaTable.forName(sess, CLIMA).alias("t")
        .merge(final.alias("s"), "t.departamento_id = s.departamento_id AND t.fecha = s.fecha")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


(
    spark.readStream.table(f"{B}.nasa_power_raw")
    .writeStream
    .foreachBatch(procesar_clima)
    .option("checkpointLocation", f"{CHECKPOINTS}/silver/clima_diario/_checkpoint")
    .trigger(availableNow=True)
    .start()
    .awaitTermination()
)

# COMMAND ----------

# MAGIC %md ## 4 · Chequeos finales

# COMMAND ----------

display(spark.sql(f"""
SELECT 'dim_departamento' AS tabla, count(*) AS filas FROM {S}.dim_departamento
UNION ALL SELECT 'fct_produccion', count(*) FROM {S}.fct_produccion
UNION ALL SELECT 'cuarentena_produccion', count(*) FROM {S}.cuarentena_produccion
UNION ALL SELECT 'departamentos_sin_match', count(*) FROM {S}.departamentos_sin_match
UNION ALL SELECT 'fct_clima_diario', count(*) FROM {S}.fct_clima_diario
"""))

display(spark.sql(f"""
SELECT cultivo, count(DISTINCT departamento_id) AS deptos, min(anio_inicio) AS desde, max(anio_inicio) AS hasta,
       round(sum(produccion_tn) / 1e6, 1) AS produccion_total_mill_tn
FROM {S}.fct_produccion
WHERE cultivo IN ('soja', 'maiz', 'trigo', 'girasol')
GROUP BY cultivo ORDER BY cultivo
"""))

display(spark.sql(f"SELECT * FROM {S}.dq_log WHERE run_ts = (SELECT max(run_ts) FROM {S}.dq_log) ORDER BY filas_fallidas DESC"))