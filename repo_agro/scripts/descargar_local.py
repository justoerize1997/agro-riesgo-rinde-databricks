"""
descargar_local.py — Baja Georef y NASA POWER en TU computadora y arma un ZIP para subir a Databricks.

Por qué: Databricks Free Edition bloquea la salida a apis.datos.gob.ar y power.larc.nasa.gov.
El ZIP respeta la misma estructura de carpetas que usa el notebook 01_bronze_agro, así que
el resto del pipeline no cambia.

Requisitos: Python 3.9+ (no hace falta instalar nada).

Uso:
    python descargar_local.py
    python descargar_local.py --provincias 06,14,82 --workers 4
    python descargar_local.py --desde 20260101          # solo días nuevos (actualización)

Resultado:
    landing_agro/                       ← carpeta de trabajo (permite retomar si se corta)
    landing_agro_AAAAMMDD.zip           ← lo subís a /Volumes/<catalog>/bronze/landing/_uploads/
"""
import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone

GEOREF_URL = "https://apis.datos.gob.ar/georef/api/departamentos"
POWER_URL = "https://power.larc.nasa.gov/api/temporal/daily/point"
PARAMS_NASA = "PRECTOTCORR,T2M_MAX,T2M_MIN,ALLSKY_SFC_SW_DWN,RH2M,GWETROOT"


def get_json(url, params, reintentos=4, timeout=300):
    full = f"{url}?{urllib.parse.urlencode(params)}"
    req = urllib.request.Request(full, headers={"User-Agent": "curso-databricks-agro/1.0"})
    for intento in range(1, reintentos + 1):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            if e.code in (429, 500, 502, 503, 504) and intento < reintentos:
                time.sleep(15 * intento)
                continue
            raise RuntimeError(f"HTTP {e.code} en {full[:120]}: {e.read()[:300]!r}")
        except (urllib.error.URLError, TimeoutError) as e:
            if intento < reintentos:
                time.sleep(10 * intento)
                continue
            raise RuntimeError(f"Sin conexión con {url}: {e}")


def bajar_georef(provincias, salida):
    snapshot = date.today().isoformat()
    carpeta = os.path.join(salida, "georef", f"snapshot_date={snapshot}")
    os.makedirs(carpeta, exist_ok=True)
    ingested_at = datetime.now(timezone.utc).isoformat()
    deps_todos = []
    with open(os.path.join(carpeta, "departamentos.jsonl"), "w", encoding="utf-8") as f:
        for prov in provincias:
            data = get_json(GEOREF_URL, {"provincia": prov, "max": 1000})
            deps = data.get("departamentos", [])
            for d in deps:
                d["_ingested_at"] = ingested_at
                f.write(json.dumps(d, ensure_ascii=False) + "\n")
            deps_todos.extend(deps)
            print(f"Georef provincia {prov}: {len(deps)} departamentos")
    return deps_todos


def bajar_nasa(dep, desde, hasta, salida):
    dep_id = str(dep["id"])
    lat, lon = dep.get("centroide", {}).get("lat"), dep.get("centroide", {}).get("lon")
    if lat is None or lon is None:
        return dep_id, "sin centroide"
    carpeta = os.path.join(salida, "nasa_power", f"departamento_id={dep_id}")
    archivo = os.path.join(carpeta, f"{desde}_{hasta}.json")
    if os.path.exists(archivo):
        return dep_id, "ya estaba"
    params = {"parameters": PARAMS_NASA, "community": "AG", "latitude": round(lat, 4),
              "longitude": round(lon, 4), "start": desde, "end": hasta, "format": "JSON",
              "time-standard": "LST"}
    payload = get_json(POWER_URL, params)
    os.makedirs(carpeta, exist_ok=True)
    tmp = archivo + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f)
    os.replace(tmp, archivo)  # escritura atómica: un corte no deja archivos a medias
    return dep_id, "ok"


def armar_zip(salida):
    nombre = f"landing_agro_{date.today():%Y%m%d}.zip"
    n = 0
    with zipfile.ZipFile(nombre, "w", zipfile.ZIP_DEFLATED) as zf:
        for raiz, _, archivos in os.walk(salida):
            for a in archivos:
                if a.endswith(".tmp"):
                    continue
                ruta = os.path.join(raiz, a)
                zf.write(ruta, os.path.relpath(ruta, salida).replace(os.sep, "/"))
                n += 1
    return nombre, n


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--provincias", default="06,14,82,30,42", help="Códigos INDEC separados por coma")
    ap.add_argument("--desde", default="19810101", help="AAAAMMDD (NASA diario arranca en 1981)")
    ap.add_argument("--hasta", default=(date.today() - timedelta(days=7)).strftime("%Y%m%d"))
    ap.add_argument("--workers", type=int, default=3, help="Descargas en paralelo (no más de 4, es un servicio público)")
    ap.add_argument("--salida", default="landing_agro")
    a = ap.parse_args()

    provincias = [p.strip() for p in a.provincias.split(",") if p.strip()]
    deps = bajar_georef(provincias, a.salida)
    print(f"\nNASA POWER {a.desde} → {a.hasta} para {len(deps)} departamentos (puede tardar bastante)...")

    errores = []
    with ThreadPoolExecutor(max_workers=min(a.workers, 4)) as ex:
        futuros = {ex.submit(bajar_nasa, d, a.desde, a.hasta, a.salida): d for d in deps}
        for i, fut in enumerate(as_completed(futuros), start=1):
            d = futuros[fut]
            try:
                dep_id, estado = fut.result()
                print(f"[{i}/{len(deps)}] {dep_id} {d.get('nombre')}: {estado}")
            except Exception as e:
                errores.append((d.get("id"), str(e)))
                print(f"[{i}/{len(deps)}] ✖ {d.get('id')} {d.get('nombre')}: {e}")

    if errores:
        print(f"\n⚠ {len(errores)} departamentos fallaron. Volvé a correr el script: retoma solo los que faltan.")
    nombre, n = armar_zip(a.salida)
    print(f"\n✔ {nombre} ({n} archivos). Subilo a /Volumes/<catalog>/bronze/landing/_uploads/")
    return 1 if errores else 0


if __name__ == "__main__":
    sys.exit(main())
