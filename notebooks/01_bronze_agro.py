# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 · Bronze — Ingesta Agro (Georef + NASA POWER + MAGyP)
# MAGIC
# MAGIC **Proyecto:** Riesgo de rinde por departamento para una aseguradora / banco agro
# MAGIC
# MAGIC | Fuente | Qué trae | Cómo entra | Tabla Bronze |
# MAGIC |---|---|---|---|
# MAGIC | API Georef (datos.gob.ar) | Departamentos + centroide lat/lon | API → JSON lines → snapshot diario | `georef_departamentos_raw` |
# MAGIC | NASA POWER (comunidad AG) | Clima diario por departamento desde 1981 | API incremental con tabla de control → Auto Loader | `nasa_power_raw` |
# MAGIC | MAGyP Estimaciones agrícolas | Sembrado, cosechado, producción, rinde por campaña y depto | CSV subido a un Volume → Auto Loader | `magyp_estimaciones_raw` |
# MAGIC
# MAGIC Ninguna de las tres APIs pide key. El notebook es **idempotente**: si se corta, lo volvés a correr y sigue donde quedó.

# COMMAND ----------

# MAGIC %md ## 0 · Parámetros

# COMMAND ----------

dbutils.widgets.text("catalog", "agro")
# Códigos INDEC de provincia: 06 Buenos Aires, 14 Córdoba, 82 Santa Fe, 30 Entre Ríos, 42 La Pampa,
# 86 Santiago del Estero, 22 Chaco, 66 Salta, 90 Tucumán
dbutils.widgets.text("provincias", "06,14,82,30,42")
dbutils.widgets.text("nasa_params", "PRECTOTCORR,T2M_MAX,T2M_MIN,ALLSKY_SFC_SW_DWN,RH2M,GWETROOT")
dbutils.widgets.text("start_date", "19810101")   # NASA POWER diario arranca en 1981
dbutils.widgets.text("lag_days", "7")            # NASA publica con unos días de demora
dbutils.widgets.text("max_calls", "120")         # departamentos por corrida
dbutils.widgets.text("magyp_csv_sep", ",")       # si el CSV viene con ';' cambialo acá
dbutils.widgets.text("magyp_encoding", "UTF-8")  # probá 'ISO-8859-1' si ves caracteres raros
# api      = el notebook llama a Georef y NASA (necesita salida a internet)
# archivos = los bajás en tu PC con descargar_local.py y subís el ZIP a /Volumes/<catalog>/bronze/landing/_uploads/
#            (Databricks Free Edition bloquea esos dominios)
dbutils.widgets.dropdown("modo_ingesta", "archivos", ["api", "archivos"])

CATALOG     = dbutils.widgets.get("catalog")
PROVINCIAS  = [p.strip() for p in dbutils.widgets.get("provincias").split(",") if p.strip()]
NASA_PARAMS = dbutils.widgets.get("nasa_params")
START_DATE  = dbutils.widgets.get("start_date")
LAG_DAYS    = int(dbutils.widgets.get("lag_days"))
MAX_CALLS   = int(dbutils.widgets.get("max_calls"))
CSV_SEP     = dbutils.widgets.get("magyp_csv_sep")
CSV_ENC     = dbutils.widgets.get("magyp_encoding")
MODO        = dbutils.widgets.get("modo_ingesta")

LANDING     = f"/Volumes/{CATALOG}/bronze/landing"
CHECKPOINTS = f"/Volumes/{CATALOG}/bronze/checkpoints"
NASA_STATE  = f"{CATALOG}.bronze.nasa_power_state"

GEOREF_URL = "https://apis.datos.gob.ar/georef/api/departamentos"
POWER_URL  = "https://power.larc.nasa.gov/api/temporal/daily/point"

# COMMAND ----------

# MAGIC %md ## 1 · Setup de Unity Catalog (idempotente)

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
for schema in ["bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.landing")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.checkpoints")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {NASA_STATE} (
  departamento_id STRING,
  lat             DOUBLE,
  lon             DOUBLE,
  last_date       DATE,     -- último día con dato válido ya descargado
  status          STRING,   -- PENDING | OK | ERROR
  error_msg       STRING,
  updated_at      TIMESTAMP
)
COMMENT 'Control de ingesta incremental de NASA POWER por departamento'
""")

# COMMAND ----------

import json
import os
import re
import time
import unicodedata
from datetime import date, datetime, timedelta, timezone

import requests
from pyspark.sql import functions as F

http = requests.Session()
http.headers.update({"User-Agent": "databricks-curso-agro/1.0"})


def get_json(url, params, max_retries=4, timeout=120):
    """GET con reintentos y backoff ante 429/5xx o cortes de red."""
    for attempt in range(1, max_retries + 1):
        try:
            r = http.get(url, params=params, timeout=timeout)
        except requests.RequestException as e:
            wait = 10 * attempt
            print(f"  red: {e} → reintento {attempt}/{max_retries} en {wait}s")
            time.sleep(wait)
            continue
        if r.status_code == 429 or r.status_code >= 500:
            wait = 15 * attempt
            print(f"  HTTP {r.status_code} → reintento {attempt}/{max_retries} en {wait}s")
            time.sleep(wait)
            continue
        if r.status_code >= 400:
            raise RuntimeError(f"HTTP {r.status_code}: {r.text[:500]}")
        return r.json()
    raise RuntimeError(f"Fallaron {max_retries} intentos contra {url}")

# COMMAND ----------

# MAGIC %md ## 1b · (modo `archivos`) Desempaquetar el ZIP subido desde la PC
# MAGIC Subir `landing_agro_AAAAMMDD.zip` (generado por `descargar_local.py`) a la carpeta `_uploads` del volume
# MAGIC `bronze.landing`. Esta celda lo descomprime en Landing con la misma estructura que usaría la API
# MAGIC y lo mueve a `_uploads/procesados/` para no procesarlo dos veces.

# COMMAND ----------

import shutil
import zipfile

UPLOADS = f"{LANDING}/_uploads"
os.makedirs(f"{LANDING}/_procesados", exist_ok=True)
if MODO == "archivos":
    zips = sorted(f for f in os.listdir(UPLOADS) if f.lower().endswith(".zip"))
    if not zips:
        print(f"⚠ No hay ZIP en {UPLOADS}. Si ya los procesaste antes, está todo bien: sigo con lo que hay en Landing.")
    for z in zips:
        with zipfile.ZipFile(f"{UPLOADS}/{z}") as zf:
            miembros = [m for m in zf.namelist() if m.startswith(("georef/", "nasa_power/")) and not m.endswith("/")]
            for m in miembros:
                destino = f"{LANDING}/{m}"
                os.makedirs(os.path.dirname(destino), exist_ok=True)
                with zf.open(m) as src, open(destino, "wb") as dst:
                    shutil.copyfileobj(src, dst)
        shutil.move(f"{UPLOADS}/{z}", f"{LANDING}/_procesados/{z}")
        print(f"✔ {z}: {len(miembros)} archivos desempaquetados")

# COMMAND ----------

# MAGIC %md ## 2 · Georef → `bronze.georef_departamentos_raw`
# MAGIC Un snapshot por día. Si se corre dos veces el mismo día, reemplaza el snapshot de ese día (no duplica).
# MAGIC En modo `archivos` toma el snapshot más reciente que se sube.

# COMMAND ----------

if MODO == "api":
    snapshot = date.today().isoformat()
    georef_dir = f"{LANDING}/georef/snapshot_date={snapshot}"
    os.makedirs(georef_dir, exist_ok=True)

    ingested_at = datetime.now(timezone.utc).isoformat()
    total = 0
    with open(f"{georef_dir}/departamentos.jsonl", "w", encoding="utf-8") as f:
        for prov in PROVINCIAS:
            data = get_json(GEOREF_URL, {"provincia": prov, "max": 1000})
            deps = data.get("departamentos", [])
            for d in deps:
                d["_ingested_at"] = ingested_at
                f.write(json.dumps(d, ensure_ascii=False) + "\n")
            total += len(deps)
            print(f"provincia {prov}: {len(deps)} departamentos")
    print("Total:", total)
else:
    snapshots = sorted(d.split("=", 1)[1] for d in os.listdir(f"{LANDING}/georef") if d.startswith("snapshot_date="))
    if not snapshots:
        raise FileNotFoundError("No hay snapshots de Georef en Landing: subí el ZIP y corré la celda 1b.")
    snapshot = snapshots[-1]
    georef_dir = f"{LANDING}/georef/snapshot_date={snapshot}"
    print("Snapshot de Georef subido:", snapshot)

GEOREF_TABLE = f"{CATALOG}.bronze.georef_departamentos_raw"
georef_df = (
    spark.read.json(georef_dir)
    .withColumn("snapshot_date", F.lit(snapshot).cast("date"))
    .withColumn("_source_file", F.col("_metadata.file_path"))
)
writer = georef_df.write.format("delta").option("mergeSchema", "true")
if spark.catalog.tableExists(GEOREF_TABLE):
    writer.mode("overwrite").option("replaceWhere", f"snapshot_date = '{snapshot}'").saveAsTable(GEOREF_TABLE)
else:
    writer.mode("overwrite").saveAsTable(GEOREF_TABLE)

display(spark.table(GEOREF_TABLE).filter(F.col("snapshot_date") == snapshot).limit(5))

# COMMAND ----------

# MAGIC %md ## 3 · Tabla de control de NASA POWER
# MAGIC Una fila por departamento (con su centroide). Los nuevos entran como `PENDING`; los existentes conservan su avance.

# COMMAND ----------

(
    spark.table(GEOREF_TABLE)
    .filter(F.col("snapshot_date") == snapshot)
    .select(
        F.col("id").cast("string").alias("departamento_id"),
        F.col("centroide.lat").cast("double").alias("lat"),
        F.col("centroide.lon").cast("double").alias("lon"),
    )
    .dropna(subset=["lat", "lon"])
    .createOrReplaceTempView("deps_actuales")
)

spark.sql(f"""
MERGE INTO {NASA_STATE} t
USING deps_actuales s
ON t.departamento_id = s.departamento_id
WHEN MATCHED AND (t.lat <> s.lat OR t.lon <> s.lon) THEN
  UPDATE SET t.lat = s.lat, t.lon = s.lon, t.updated_at = current_timestamp()
WHEN NOT MATCHED THEN
  INSERT (departamento_id, lat, lon, last_date, status, error_msg, updated_at)
  VALUES (s.departamento_id, s.lat, s.lon, NULL, 'PENDING', NULL, current_timestamp())
""")

display(spark.sql(f"SELECT status, count(*) AS deptos, min(last_date) AS min_last, max(last_date) AS max_last FROM {NASA_STATE} GROUP BY status"))

# COMMAND ----------

# MAGIC %md ## 4 · NASA POWER: descarga incremental por departamento
# MAGIC - Primera vez: baja desde `start_date` (1981) hasta hoy − `lag_days`. Después, solo los días nuevos.
# MAGIC - Guarda la **respuesta cruda** de la API (un JSON por departamento y rango).
# MAGIC - `last_date` se calcula con el último día que trae **dato válido** (NASA usa `-999` cuando todavía no publicó).
# MAGIC   Así no quedan huecos si NASA viene atrasada.
# MAGIC - Corta en `max_calls` departamentos

# COMMAND ----------

def update_nasa_state(dep_id, last_date, status, error_msg=None):
    spark.sql(
        f"""
        UPDATE {NASA_STATE}
        SET last_date = :last_date, status = :status, error_msg = :error_msg, updated_at = current_timestamp()
        WHERE departamento_id = :dep_id
        """,
        args={"last_date": last_date, "status": status, "error_msg": error_msg, "dep_id": dep_id},
    )


def last_valid_date(payload):
    """Último día (date) en el que el primer parámetro tiene un valor distinto del fill_value."""
    fill = payload.get("header", {}).get("fill_value", -999)
    series = payload["properties"]["parameter"]
    first_param = next(iter(series.values()))
    valid = [d for d, v in first_param.items() if v is not None and v != fill]
    return datetime.strptime(max(valid), "%Y%m%d").date() if valid else None


end_dt = date.today() - timedelta(days=LAG_DAYS)
pending = spark.sql(f"""
    SELECT departamento_id, lat, lon, last_date
    FROM {NASA_STATE}
    WHERE status <> 'ERROR' AND (last_date IS NULL OR last_date < DATE'{end_dt.isoformat()}')
    ORDER BY last_date NULLS FIRST, departamento_id
    LIMIT {MAX_CALLS}
""").collect()

if MODO == "archivos":
    pending = []
    print("Modo archivos: el clima ya viene en el ZIP; no se llama a NASA desde acá.")
print(f"Departamentos a actualizar en esta corrida: {len(pending)} (hasta {end_dt})")

ok = err = 0
for row in pending:
    start_dt = row.last_date + timedelta(days=1) if row.last_date else datetime.strptime(START_DATE, "%Y%m%d").date()
    if start_dt > end_dt:
        continue
    params = {
        "parameters": NASA_PARAMS,
        "community": "AG",
        "latitude": round(row.lat, 4),
        "longitude": round(row.lon, 4),
        "start": start_dt.strftime("%Y%m%d"),
        "end": end_dt.strftime("%Y%m%d"),
        "format": "JSON",
        "time-standard": "LST",
    }
    try:
        payload = get_json(POWER_URL, params, timeout=300)
        new_last = last_valid_date(payload)
        if new_last is None:
            print(f"  {row.departamento_id}: sin datos nuevos todavía")
            continue

        folder = f"{LANDING}/nasa_power/departamento_id={row.departamento_id}"
        os.makedirs(folder, exist_ok=True)
        fname = f"{folder}/{params['start']}_{params['end']}.json"
        with open(fname, "w", encoding="utf-8") as f:
            json.dump(payload, f)

        update_nasa_state(row.departamento_id, new_last, "OK")
        ok += 1
        print(f"  ✔ {row.departamento_id}: {params['start']} → {new_last}")
    except Exception as e:
        update_nasa_state(row.departamento_id, row.last_date, "ERROR", str(e)[:1000])
        err += 1
        print(f"  ✖ {row.departamento_id}: {e}")
    time.sleep(1)  # uso respetuoso de un servicio público

print(f"OK: {ok} | errores: {err}")
display(spark.sql(f"SELECT status, count(*) AS deptos, min(last_date) AS min_last, max(last_date) AS max_last FROM {NASA_STATE} GROUP BY status"))

# COMMAND ----------

# MAGIC %md
# MAGIC Para reintentar los que fallaron:
# MAGIC ```sql
# MAGIC UPDATE agro.bronze.nasa_power_state SET status = 'PENDING', error_msg = NULL WHERE status = 'ERROR'
# MAGIC ```

# COMMAND ----------

# MAGIC %md ## 5 · Landing NASA → `bronze.nasa_power_raw` (Auto Loader)

# COMMAND ----------

(
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "text")
    .option("wholetext", "true")
    .option("cloudFiles.schemaLocation", f"{CHECKPOINTS}/nasa_power/_schema")
    .load(f"{LANDING}/nasa_power")
    .select(
        F.regexp_extract(F.col("_metadata.file_path"), r"departamento_id=([^/]+)", 1).alias("departamento_id"),
        F.col("value").alias("raw_json"),
        F.col("_metadata.file_path").alias("_source_file"),
        F.current_timestamp().alias("_loaded_at"),
    )
    .writeStream
    .option("checkpointLocation", f"{CHECKPOINTS}/nasa_power/_checkpoint")
    .trigger(availableNow=True)
    .toTable(f"{CATALOG}.bronze.nasa_power_raw")
    .awaitTermination()
)

# COMMAND ----------

# MAGIC %md ### Vista previa de cómo se va a parsear en Silver

# COMMAND ----------

power_schema = "header STRUCT<fill_value: DOUBLE>, properties STRUCT<parameter: MAP<STRING, MAP<STRING, DOUBLE>>>"

preview = (
    spark.table(f"{CATALOG}.bronze.nasa_power_raw")
    .limit(1)
    .withColumn("j", F.from_json("raw_json", power_schema))
    .select("departamento_id", F.col("j.header.fill_value").alias("fill"),
            F.explode("j.properties.parameter").alias("parametro", "serie"))
    .select("departamento_id", "fill", "parametro", F.explode("serie").alias("fecha_txt", "valor"))
    .select(
        "departamento_id", "parametro",
        F.to_date("fecha_txt", "yyyyMMdd").alias("fecha"),
        F.when(F.col("valor") == F.col("fill"), None).otherwise(F.col("valor")).alias("valor"),
    )
)
display(preview.orderBy(F.desc("fecha")).limit(20))

# COMMAND ----------

# MAGIC %md ## 6 · MAGyP Estimaciones agrícolas → `bronze.magyp_estimaciones_raw`
# MAGIC
# MAGIC **Paso manual (una vez por semestre):**
# MAGIC 1. Descargar el CSV de https://datosestimaciones.magyp.gob.ar (Reportes → Estimaciones) o desde
# MAGIC    datos.gob.ar → *Agricultura - Estimaciones agrícolas*.
# MAGIC 2. Subir en Catalog Explorer al Volume `bronze.landing`, carpeta `magyp/estimaciones/`
# MAGIC    (usá un nombre con fecha, por ejemplo `estimaciones_2026-11-12.csv`).
# MAGIC
# MAGIC Los nombres de columna cambian entre versiones del archivo ("Sup. Sembrada", "superficie_sembrada_ha", etc.),
# MAGIC así que acá **solo los normalizamos** (minúsculas, sin tildes, `_` en vez de espacios y puntos) y dejamos todo como texto.
# MAGIC El mapeo a nombres finales y los tipos se hacen en Silver.

# COMMAND ----------

MAGYP_DIR = f"{LANDING}/magyp/estimaciones"
os.makedirs(MAGYP_DIR, exist_ok=True)


def normalize_col(name: str) -> str:
    if name.startswith("_"):
        return name  # columnas técnicas (p. ej. _rescued_data)
    s = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    s = re.sub(r"[^a-z0-9]+", "_", s.lower()).strip("_")
    return s or "col"


csv_files = [f for f in os.listdir(MAGYP_DIR) if f.lower().endswith(".csv")]
if not csv_files:
    print(f"⚠ No hay CSV en {MAGYP_DIR}. Subí el archivo del MAGyP y volvé a correr esta celda.")
else:
    magyp_stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("sep", CSV_SEP)
        .option("encoding", CSV_ENC)
        .option("cloudFiles.inferColumnTypes", "false")  # todo string en Bronze
        .option("cloudFiles.schemaLocation", f"{CHECKPOINTS}/magyp/_schema")
        .load(MAGYP_DIR)
    )
    renamed = magyp_stream.select([F.col(f"`{c}`").alias(normalize_col(c)) for c in magyp_stream.columns])
    (
        renamed
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_loaded_at", F.current_timestamp())
        .writeStream
        .option("checkpointLocation", f"{CHECKPOINTS}/magyp/_checkpoint")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(f"{CATALOG}.bronze.magyp_estimaciones_raw")
        .awaitTermination()
    )
    display(spark.table(f"{CATALOG}.bronze.magyp_estimaciones_raw").limit(10))

# COMMAND ----------

# MAGIC %md ## 7 · Resumen de Bronze

# COMMAND ----------

for t in ["georef_departamentos_raw", "nasa_power_raw", "magyp_estimaciones_raw"]:
    full = f"{CATALOG}.bronze.{t}"
    n = spark.table(full).count() if spark.catalog.tableExists(full) else "—"
    print(f"{t:28s} {n}")