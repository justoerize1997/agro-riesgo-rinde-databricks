# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · SCD tipo 2 — Historial de departamentos
# MAGIC
# MAGIC **Problema:** `silver.dim_departamento` es SCD tipo 1: cuando Georef cambia un nombre, un límite o un centroide,
# MAGIC el valor anterior se pisa y se pierde. Para auditar estimaciones viejas hace falta saber **cómo era el departamento en ese momento**.
# MAGIC
# MAGIC **Solución:** `silver.dim_departamento_scd2` guarda una fila por **versión** de cada departamento.
# MAGIC
# MAGIC | Columna | Rol |
# MAGIC |---|---|
# MAGIC | `departamento_sk` | **Clave sustituta** (identity): identifica la versión |
# MAGIC | `departamento_id` | Clave natural (código INDEC): identifica el departamento |
# MAGIC | `departamento_nombre`, `provincia_id`, `provincia_nombre`, `lat`, `lon` | Atributos con historial |
# MAGIC | `hash_atributos` | Huella de los atributos: si cambia, hay una versión nueva |
# MAGIC | `fecha_inicio` | Desde cuándo vale la versión (fecha del snapshot de Georef) |
# MAGIC | `fecha_fin` | Hasta cuándo vale (`9999-12-31` si sigue vigente) |
# MAGIC | `es_vigente` | `true` solo en la versión actual |
# MAGIC
# MAGIC **Fuente:** los snapshots de `bronze.georef_departamentos_raw` (uno por `snapshot_date`), procesados en orden.
# MAGIC Es idempotente: `silver.scd2_control` registra qué snapshots ya se aplicaron.

# COMMAND ----------

dbutils.widgets.text("catalog", "agro")
dbutils.widgets.dropdown("modo", "normal", ["normal", "demo"])
dbutils.widgets.text("demo_departamento_id", "")
dbutils.widgets.text("demo_nuevo_nombre", "")

CATALOG = dbutils.widgets.get("catalog")
MODO    = dbutils.widgets.get("modo")
B, S    = f"{CATALOG}.bronze", f"{CATALOG}.silver"
RAW     = f"{B}.georef_departamentos_raw"
DIM     = f"{S}.dim_departamento_scd2"
CONTROL = f"{S}.scd2_control"
FIN_ABIERTO = "9999-12-31"

from datetime import date, timedelta
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md ## 1 · Tablas

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {DIM} (
  departamento_sk     BIGINT GENERATED ALWAYS AS IDENTITY,
  departamento_id     STRING  NOT NULL,
  departamento_nombre STRING,
  provincia_id        STRING,
  provincia_nombre    STRING,
  lat                 DOUBLE,
  lon                 DOUBLE,
  hash_atributos      STRING  NOT NULL,
  fecha_inicio        DATE    NOT NULL,
  fecha_fin           DATE    NOT NULL,
  es_vigente          BOOLEAN NOT NULL,
  _updated_at         TIMESTAMP
)
CLUSTER BY (departamento_id)
COMMENT 'Dimensión de departamentos con historial (SCD tipo 2). Una fila por versión.'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CONTROL} (
  snapshot_date   DATE,
  procesado_ts    TIMESTAMP,
  versiones_nuevas BIGINT,
  versiones_cerradas BIGINT
)
COMMENT 'Snapshots de Georef ya aplicados a dim_departamento_scd2'
""")

# COMMAND ----------

# MAGIC %md ## 2 · Demo: simular un snapshot nuevo con un cambio (solo con `modo = demo`)
# MAGIC
# MAGIC Georef cambia pocas veces. Para demostrar el SCD2, este paso agrega a Bronze un snapshot **nuevo** (con fecha posterior),
# MAGIC copia del último, donde **un** departamento cambia de nombre. Queda marcado con `_source_file = 'demo_scd2'` para que sea trazable.

# COMMAND ----------

if MODO == "demo":
    raw = spark.table(RAW)
    ultimo = raw.agg(F.max("snapshot_date")).first()[0]
    base = raw.filter(F.col("snapshot_date") == ultimo)

    dep_id = dbutils.widgets.get("demo_departamento_id").strip()
    if not dep_id:
        dep_id = base.select(F.col("id").cast("string").alias("id")).orderBy("id").first()["id"]
    fila = base.filter(F.col("id").cast("string") == dep_id).select("nombre").first()
    if fila is None:
        raise ValueError(f"No existe el departamento {dep_id} en el snapshot {ultimo}")
    nuevo_nombre = dbutils.widgets.get("demo_nuevo_nombre").strip() or f"{fila['nombre']} (nombre actualizado)"

    fecha_demo = max(date.today(), ultimo + timedelta(days=1))
    demo = (
        base.withColumn("nombre", F.when(F.col("id").cast("string") == dep_id, F.lit(nuevo_nombre)).otherwise(F.col("nombre")))
            .withColumn("snapshot_date", F.lit(fecha_demo).cast("date"))
            .withColumn("_source_file", F.lit("demo_scd2"))
    )
    (demo.write.mode("overwrite").option("replaceWhere", f"snapshot_date = '{fecha_demo}'").saveAsTable(RAW))
    print(f"Snapshot demo {fecha_demo}: departamento {dep_id} '{fila['nombre']}' → '{nuevo_nombre}'")

# COMMAND ----------

# MAGIC %md ## 3 · Aplicar los snapshots pendientes, en orden

# COMMAND ----------

def preparar(snapshot):
    """Filas del snapshot con los atributos versionados y su hash."""
    return (
        spark.table(RAW)
        .filter(F.col("snapshot_date") == snapshot)
        .select(
            F.col("id").cast("string").alias("departamento_id"),
            F.col("nombre").alias("departamento_nombre"),
            F.col("provincia.id").cast("string").alias("provincia_id"),
            F.col("provincia.nombre").alias("provincia_nombre"),
            F.col("centroide.lat").cast("double").alias("lat"),
            F.col("centroide.lon").cast("double").alias("lon"),
        )
        .dropDuplicates(["departamento_id"])
        .withColumn("hash_atributos", F.sha2(F.concat_ws("||",
            F.coalesce(F.col("departamento_nombre"), F.lit("")),
            F.coalesce(F.col("provincia_id"), F.lit("")),
            F.coalesce(F.col("provincia_nombre"), F.lit("")),
            F.coalesce(F.round("lat", 4).cast("string"), F.lit("")),
            F.coalesce(F.round("lon", 4).cast("string"), F.lit("")),
        ), 256))
        .withColumn("fecha_snapshot", F.lit(snapshot).cast("date"))
    )


def aplicar_snapshot(snapshot):
    src = preparar(snapshot)
    src.createOrReplaceTempView("scd2_src")
    vigentes_antes = spark.table(DIM).filter("es_vigente").count()
    filas_snapshot = src.count()
    # Protección: un snapshot incompleto no debe cerrar departamentos en masa
    cerrar_ausentes = vigentes_antes == 0 or filas_snapshot >= 0.9 * vigentes_antes
    fin = (snapshot - timedelta(days=1)).isoformat()

    clausula_ausentes = f"""
      WHEN NOT MATCHED BY SOURCE AND t.es_vigente THEN
        UPDATE SET t.fecha_fin = DATE'{fin}', t.es_vigente = false, t._updated_at = current_timestamp()
    """ if cerrar_ausentes else ""

    # Truco clásico de SCD2 en un solo MERGE:
    #  - cada fila del snapshot entra con merge_key = departamento_id (cierra la versión vigente si cambió)
    #  - las filas que cambiaron entran otra vez con merge_key = NULL (no matchean → se insertan como versión nueva)
    spark.sql(f"""
    MERGE INTO {DIM} t
    USING (
      SELECT s.departamento_id AS merge_key, s.* FROM scd2_src s
      UNION ALL
      SELECT NULL AS merge_key, s.*
      FROM scd2_src s
      JOIN {DIM} d ON d.departamento_id = s.departamento_id AND d.es_vigente AND d.hash_atributos <> s.hash_atributos
    ) s
    ON t.departamento_id = s.merge_key AND t.es_vigente
    WHEN MATCHED AND t.hash_atributos <> s.hash_atributos THEN
      UPDATE SET t.fecha_fin = date_sub(s.fecha_snapshot, 1), t.es_vigente = false, t._updated_at = current_timestamp()
    WHEN NOT MATCHED THEN
      INSERT (departamento_id, departamento_nombre, provincia_id, provincia_nombre, lat, lon,
              hash_atributos, fecha_inicio, fecha_fin, es_vigente, _updated_at)
      VALUES (s.departamento_id, s.departamento_nombre, s.provincia_id, s.provincia_nombre, s.lat, s.lon,
              s.hash_atributos, s.fecha_snapshot, DATE'{FIN_ABIERTO}', true, current_timestamp())
    {clausula_ausentes}
    """)

    nuevas = spark.table(DIM).filter(F.col("fecha_inicio") == snapshot).count()
    cerradas = spark.table(DIM).filter(F.col("fecha_fin") == F.lit(fin).cast("date")).count()
    spark.createDataFrame([(snapshot, nuevas, cerradas)], "snapshot_date DATE, versiones_nuevas BIGINT, versiones_cerradas BIGINT") \
        .withColumn("procesado_ts", F.current_timestamp()) \
        .select("snapshot_date", "procesado_ts", "versiones_nuevas", "versiones_cerradas") \
        .write.mode("append").saveAsTable(CONTROL)
    print(f"Snapshot {snapshot}: {nuevas} versiones nuevas, {cerradas} cerradas"
          + ("" if cerrar_ausentes else " (snapshot incompleto: no se cerraron ausentes)"))


procesados = {r[0] for r in spark.table(CONTROL).select("snapshot_date").collect()}
pendientes = sorted(r[0] for r in spark.table(RAW).select("snapshot_date").distinct().collect()
                    if r[0] not in procesados)
print("Snapshots pendientes:", pendientes or "ninguno")
for snap in pendientes:
    aplicar_snapshot(snap)

# COMMAND ----------

# MAGIC %md ## 4 · Evidencias

# COMMAND ----------

# MAGIC %md ### 4.1 Controles: una sola versión vigente por departamento y sin solapamientos

# COMMAND ----------

display(spark.sql(f"""
SELECT
  count(*)                                         AS versiones_totales,
  count_if(es_vigente)                             AS versiones_vigentes,
  count(DISTINCT departamento_id)                  AS departamentos,
  count(DISTINCT departamento_sk) = count(*)       AS sk_unica,
  (SELECT count(*) FROM (SELECT departamento_id FROM {DIM} WHERE es_vigente
                         GROUP BY departamento_id HAVING count(*) > 1)) AS deptos_con_2_vigentes
FROM {DIM}
"""))

# COMMAND ----------

# MAGIC %md ### 4.2 Departamentos con más de una versión (el cambio y su versión anterior)

# COMMAND ----------

display(spark.sql(f"""
SELECT departamento_sk, departamento_id, departamento_nombre, provincia_nombre,
       fecha_inicio, fecha_fin, es_vigente
FROM {DIM}
WHERE departamento_id IN (SELECT departamento_id FROM {DIM} GROUP BY departamento_id HAVING count(*) > 1)
ORDER BY departamento_id, fecha_inicio
"""))

# COMMAND ----------

# MAGIC %md ### 4.3 Consulta "como era en una fecha" (point-in-time)

# COMMAND ----------

fecha_consulta = spark.table(CONTROL).agg(F.min("snapshot_date")).first()[0]
display(spark.sql(f"""
SELECT departamento_sk, departamento_id, departamento_nombre, fecha_inicio, fecha_fin
FROM {DIM}
WHERE DATE'{fecha_consulta}' BETWEEN fecha_inicio AND fecha_fin
  AND departamento_id IN (SELECT departamento_id FROM {DIM} GROUP BY departamento_id HAVING count(*) > 1)
"""))

# COMMAND ----------

display(spark.table(CONTROL).orderBy("snapshot_date"))
