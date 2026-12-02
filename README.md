# Riesgo de rinde agrícola por departamento · Pipeline end-to-end en Databricks

Proyecto final de Data Engineering. Pipeline **Bronze → Silver → Gold → capa semántica → dashboard** que estima, **antes de la cosecha**, el riesgo de que el rinde de soja y maíz quede por debajo de su tendencia en cada departamento de la región pampeana argentina.

---

## 1. Problema de negocio y objetivo

Una aseguradora o un banco agrícola necesita saber **dónde** se va a perder rinde **antes** de que se publiquen los datos oficiales de cosecha. Así puede ajustar primas, reservas y límites de crédito con anticipación.

**Preguntas que responde el proyecto:**

1. ¿Qué departamentos tienen riesgo **alto, medio o bajo** de rendir por debajo de la tendencia en la campaña en curso?
2. ¿Cómo evolucionaron el rinde y la producción, y qué campañas sufrieron más (por ejemplo, la sequía 2022/23)?
3. ¿El modelo predice mejor que una regla simple (la tendencia)? ¿Anticipó la sequía?

**Alcance:** soja y maíz en Buenos Aires, Córdoba, Santa Fe, Entre Ríos y La Pampa (≈170 departamentos), campañas 1990/91 en adelante.

---

## 2. Arquitectura

```mermaid
flowchart LR
    subgraph Fuentes
        A1[Georef API<br/>departamentos]
        A2[NASA POWER API<br/>clima diario]
        A3[MAGyP<br/>estimaciones agrícolas CSV]
    end
    subgraph Local
        L[descargar_local.py<br/>ZIP]
    end
    subgraph Databricks["Databricks · Unity Catalog (catálogo agro)"]
        V[(Volume<br/>bronze.landing)]
        B[Bronze<br/>datos crudos]
        S[Silver<br/>limpio, tipado, conformado<br/>+ calidad de datos]
        G[Gold<br/>panel de rinde, features,<br/>modelo y riesgo]
        M[Capa semántica<br/>metric views]
        ML[MLflow + UC Registry<br/>modelo champion]
    end
    PBI[Power BI<br/>3 hojas]

    A1 --> L
    A2 --> L
    L --> V
    A3 --> V
    V -->|Auto Loader| B --> S --> G --> M -->|vistas rpt_| PBI
    G <--> ML
```

**Arquitectura medallion:**

| Capa | Rol | Formato |
|---|---|---|
| Landing | Archivos tal cual llegan (ZIP, JSON, CSV) | Volume de Unity Catalog |
| Bronze | Copia fiel de la fuente + metadatos de carga (archivo, fecha) | Delta |
| Silver | Tipos correctos, nulos tratados, sin duplicados, departamentos conformados, reglas de calidad | Delta + Change Data Feed |
| Gold | Modelo para análisis y ML: panel de rinde, ventanas climáticas, features, predicciones y riesgo | Delta |
| Semántica | Métricas definidas una sola vez (metric views) y vistas de consumo `rpt_` | Vistas |

---

## 3. Fuentes de datos

| Fuente | Qué aporta | Formato | Forma de carga |
|---|---|---|---|
| [Georef (datos.gob.ar)](https://apis.datos.gob.ar/georef/) | Departamentos: código INDEC, nombre, provincia, centroide | JSON | Snapshot por fecha (`snapshot_date=AAAA-MM-DD`) |
| [NASA POWER](https://power.larc.nasa.gov/) | Clima diario por departamento desde 1981: lluvia, temperatura máx./mín., radiación, humedad, humedad de suelo | JSON (claves = fechas) | Un archivo por departamento, incremental con Auto Loader |
| [MAGyP – Estimaciones agrícolas](https://datosestimaciones.magyp.gob.ar/) | Superficie sembrada/cosechada, producción y rinde por departamento, cultivo y campaña | CSV | Archivo completo, Auto Loader |

> **Nota:** Databricks Free Edition restringe la salida a internet. Por eso Georef y NASA POWER se descargan con `scripts/descargar_local.py` en una PC y se suben como ZIP al Volume `agro.bronze.landing/_uploads`. El notebook de Bronze descomprime el ZIP y lo mueve a `_procesados`.

---

## 4. Requisitos

- Cuenta de **Databricks** (probado en Free Edition: serverless, SQL warehouse 2X-Small).
- **Python 3.9+** en la PC local (solo librería estándar) para `descargar_local.py`.
- **Power BI Desktop** con el conector **Azure Databricks** y un token de acceso personal (PAT).
- Permisos para crear catálogos, esquemas, volumes y jobs en Unity Catalog.

---

## 5. Estructura del repositorio

```
├── README.md
├── notebooks/
│   ├── 01_bronze_agro.py        # Ingesta: unzip, Georef, NASA (Auto Loader), MAGyP (Auto Loader)
│   ├── 02_silver_agro.py        # Limpieza, tipado, conformidad de departamentos, calidad de datos
│   ├── 03_gold_agro.py          # Fenología, ventanas climáticas, panel de rinde, features
│   ├── 04_ml_rinde.py           # Entrenamiento (MLflow), backtest, scoring y tabla de riesgo
│   ├── 05_capa_semantica.py     # Comentarios, tags y metric views
│   └── 06_scd2_departamento.py  # SCD tipo 2: historial de departamentos
├── scripts/
│   └── descargar_local.py       # Descarga Georef + NASA POWER en la PC y arma el ZIP
├── sql/
│   └── vistas_powerbi.sql       # Vistas rpt_ para Power BI + GRANTs
├── dashboard/
│   ├── agro_dashboard.pbix      # Informe de Power BI
│   └── fondos/                  # Fondos de las 3 hojas (2560 × 2000)
└── docs/
    └── capturas/                # Evidencias: jobs, calidad, SCD2, dashboard
```

---

## 6. Pasos de ejecución

### 6.1 Preparar Unity Catalog (una vez)

```sql
CREATE CATALOG IF NOT EXISTS agro;
CREATE SCHEMA IF NOT EXISTS agro.bronze;
CREATE SCHEMA IF NOT EXISTS agro.silver;
CREATE SCHEMA IF NOT EXISTS agro.gold;
CREATE VOLUME IF NOT EXISTS agro.bronze.landing;
CREATE VOLUME IF NOT EXISTS agro.bronze.checkpoints;
```

### 6.2 Descargar los datos en la PC

```bash
python scripts/descargar_local.py --provincias 06,14,82,30,42 --desde 19810101 --workers 3
```

Genera `landing_agro_AAAAMMDD.zip`. El script es reanudable: si se corta, al volver a correrlo saltea los archivos ya descargados.

### 6.3 Subir los archivos al Volume

- El ZIP va a `/Volumes/agro/bronze/landing/_uploads/`.
- El CSV del MAGyP va a `/Volumes/agro/bronze/landing/magyp/`.

### 6.4 Ejecutar el pipeline

Importar los notebooks y ejecutarlos en orden, o dejar que los dispare el job (sección 9):

| Orden | Notebook | Parámetros principales |
|---|---|---|
| 1 | `01_bronze_agro` | `modo_ingesta = archivos` |
| 2 | `02_silver_agro` | `catalog = agro` |
| 3 | `03_gold_agro` | `catalog = agro` |
| 4 | `04_ml_rinde` | `modo = train` (primera vez) y después `modo = score` |
| 5 | `05_capa_semantica` | `catalog = agro` |

### 6.5 Vistas para Power BI

Ejecutar `sql/vistas_powerbi.sql` en el SQL Editor. En Power BI: **Obtener datos → Azure Databricks**, con el host y la ruta HTTP del SQL warehouse, autenticación con el token, y modo **Importar**.

---

## 7. Descripción del flujo

### Bronze: ingesta
- **Georef:** se guarda como snapshot por fecha en `bronze.georef_departamentos_raw` (`replaceWhere` por `snapshot_date`, así una re-ejecución no duplica).
- **NASA POWER:** Auto Loader (`availableNow`) lee cada JSON entero (`wholetext`) en `bronze.nasa_power_raw`. Las fechas vienen como claves del JSON y se parsean en Silver.
- **MAGyP:** Auto Loader de CSV en `bronze.magyp_estimaciones_raw`, normalizando los nombres de columnas.
- Todas las tablas guardan el **archivo de origen** y la **fecha de carga**.

**Volumen cargado:** 219 departamentos (Georef), 219 archivos de clima y 163.760 filas del MAGyP.

### Silver: transformación y limpieza

| Tabla | Grano (una fila por…) | Clave | Carga |
|---|---|---|---|
| `dim_departamento` | departamento | `departamento_id` (INDEC) | MERGE |
| `fct_produccion` | cultivo × campaña × departamento | `cultivo, anio_inicio, departamento_id` | MERGE (solo actualiza lo que cambió) |
| `fct_clima_diario` | departamento × día | `departamento_id, fecha` | Streaming + `foreachBatch` + MERGE |
| `cuarentena_produccion` | fila rechazada | — | Filas que no pasan reglas críticas, con el motivo |
| `departamentos_sin_match` | departamento sin equivalente | — | Para completar el mapeo manual |
| `dq_log` | regla × ejecución | — | Bitácora de calidad |

- **Tipos:** conversión segura compatible con ANSI (`to_num`, fechas validadas con regex). Un valor inválido queda NULL y se registra en `dq_log`; no corta el pipeline.
- **Duplicados:** `dropDuplicates` por clave de negocio antes de cada MERGE.
- **Conformidad de departamentos:** el MAGyP y Georef escriben distinto los nombres. Se cruzan en tres pasos: mapa manual → código INDEC → nombre normalizado (sin tildes, mayúsculas ni prefijos). Resultado: 96.133 filas por código y 520 por nombre.
- **Clima:** se pivotea de formato largo a ancho (una columna por variable), y los valores fuera del rango físico pasan a NULL. Resultado: 3.670.659 filas.

### Gold: modelo y métricas

| Tabla | Grano | Uso |
|---|---|---|
| `dim_fenologia` | cultivo × etapa | Ventanas del ciclo y del período crítico de cada cultivo |
| `clima_ventanas` | departamento × cultivo × campaña | Lluvia, calor y anomalías vs la normal 1991–2020 en cada ventana |
| `rinde_panel` | departamento × cultivo × campaña | Rinde real, producción, superficie perdida y **tendencia** (mediana de las 5 campañas anteriores) |
| `features_modelo` | departamento × cultivo × campaña | Panel + clima: entrada del modelo |
| `backtest_rinde` | departamento × cultivo × campaña de test | Predicción out-of-sample, para medir el modelo sin fuga de información |
| `rinde_estimado` | departamento × cultivo × campaña pendiente | Predicción del modelo *champion* |
| `riesgo_departamento` | departamento × cultivo × campaña en curso | Nivel de riesgo ALTO / MEDIO / BAJO, confianza y pérdida estimada |

**Modelo dimensional (consumo):** las tablas de hechos `rinde_panel`, `riesgo_departamento` y `backtest_rinde` se relacionan con las dimensiones de departamento (`departamento_id`), cultivo y campaña (`anio_inicio` / `campania`). En Power BI el modelo es un **esquema estrella**: `Dim Campaña` y `Dim Cultivo` filtran las vistas `rpt_` con relaciones 1:N de dirección única.

### Modelo de Machine Learning
- **Algoritmo:** `HistGradientBoostingRegressor`, uno por cultivo, con target = rinde absoluto.
- **Validación temporal:** entrenamiento con campañas anteriores a 2019/20; test desde 2019/20.
- **Línea base:** la tendencia (mediana de las 5 campañas anteriores).
- **Seguimiento:** cada versión se registra en MLflow y en el registro de Unity Catalog (`agro.gold.modelo_rinde_<cultivo>`, alias `champion`).

| Cultivo | MAE modelo (kg/ha) | MAE tendencia (kg/ha) | Mejora | Caída de la sequía 2022/23 anticipada |
|---|---|---|---|---|
| Soja | 461 | 490 | +5,9 % | 76 % |
| Maíz | 1.063 | 1.096 | +3,0 % | 72 % |

En la sequía 2022/23, soja: rinde real 1.676 kg/ha, modelo 1.967 kg/ha, tendencia 2.866 kg/ha.

### Capa semántica
- Comentarios y *tags* en todas las tablas de Gold.
- **Metric views** (YAML): `mv_produccion`, `mv_riesgo` y `mv_desempeno_modelo`. El rinde se calcula **ponderado por superficie**, nunca como promedio simple.
- **Vistas `rpt_`** para Power BI, que no lee metric views directamente.

---

## 8. Calidad de datos

- Reglas declarativas `(nombre, condición, severidad)` aplicadas con `aplicar_reglas()`:
  - **cuarentena:** la fila sale de la tabla y va a `cuarentena_produccion` con el motivo. Por ejemplo: clave nula, superficie negativa, cosechada > sembrada.
  - **advertencia:** la fila sigue, pero queda registrada. Por ejemplo: valores climáticos fuera de rango físico.
- Cada ejecución escribe en `silver.dq_log` la regla, la tabla, las filas fallidas y las filas totales.
- **Coherencia entre tablas:** los departamentos del MAGyP sin par en Georef quedan en `departamentos_sin_match` y se resuelven con `map_departamento_manual`.
- **Unicidad:** se valida la clave de negocio antes de cada MERGE.

```sql
SELECT * FROM agro.silver.dq_log
WHERE run_ts = (SELECT max(run_ts) FROM agro.silver.dq_log)
ORDER BY filas_fallidas DESC;
```

---

## 9. Orquestación

Dos **Jobs** de Databricks, con tareas encadenadas por dependencia:

| Job | Disparador | Tareas |
|---|---|---|
| `agro-actualizacion-clima` | Llegada de archivos (ZIP en `landing/_uploads`) | bronze → silver → gold → ml (score) → semántica |
| `agro-actualizacion-produccion` | Llegada de archivos (CSV del MAGyP) | bronze → silver → gold → ml (score) → semántica |

- **Disparador por llegada de archivos:** tiempo mínimo entre disparos de 5 min y espera de 2 min después del último cambio. El ZIP procesado se mueve fuera de `_uploads` para no volver a disparar el job.
- **Reintentos:** 1 reintento a los 15 min en la tarea de Bronze, que es la que depende de archivos externos.
- **Éxito o fallo:** se ve en **Jobs → Runs** (verde o rojo por tarea). Una tarea fallida se re-ejecuta con **Repair run**, sin repetir las que salieron bien.
- **Permisos:** grupos `agro_ingenieros` (gestión) y `agro_analistas` (lectura de Gold) con GRANTs de Unity Catalog.

---

## 10. Optimización

- Todas las tablas en **Delta**.
- **Liquid Clustering:** `fct_clima_diario` por `(departamento_id, fecha)` y `fct_produccion` por `(cultivo, anio_inicio)`, que son las columnas de filtro y join más usadas.
- **MERGE que solo actualiza si algo cambió:** evita reescribir archivos y versiones de más cuando el MAGyP revisa una campaña.
- **Ingesta incremental:** Auto Loader con `availableNow` procesa solo los archivos nuevos, con checkpoints en un Volume.
- **Change Data Feed** en las tablas de hechos, para auditar las revisiones de las campañas provisorias.
- **Métricas precalculadas** en la capa semántica, para que el dashboard no recalcule en cada consulta.

---

## 11. SCD tipo 2

Notebook `06_scd2_departamento`. La tabla `silver.dim_departamento_scd2` guarda el **historial de los departamentos** a partir de los snapshots de Georef. `dim_departamento` sigue siendo SCD tipo 1, con solo la versión actual, para los joins del pipeline.

| Columna | Rol |
|---|---|
| `departamento_sk` | Clave sustituta (`GENERATED ALWAYS AS IDENTITY`): identifica cada versión |
| `departamento_id` | Clave natural (código INDEC) |
| `departamento_nombre`, `provincia_*`, `lat`, `lon` | Atributos con historial |
| `hash_atributos` | SHA-256 de los atributos: si cambia, hay versión nueva |
| `fecha_inicio` / `fecha_fin` | Período de validez (`9999-12-31` = abierta) |
| `es_vigente` | `true` solo en la versión actual |

**Cómo funciona:**
- Cada snapshot pendiente se aplica en orden con **un solo MERGE**. Si el hash cambió, se cierra la versión vigente (`fecha_fin` = día anterior al snapshot, `es_vigente = false`) y se inserta la nueva.
- Los departamentos que desaparecen del snapshot se cierran, salvo que el snapshot venga incompleto (protección: menos del 90 % de los vigentes).
- `silver.scd2_control` registra los snapshots aplicados, así el proceso es idempotente.

**Demostración:** con `modo = demo`, el notebook agrega a Bronze un snapshot posterior, marcado como `_source_file = 'demo_scd2'`, donde un departamento cambia de nombre. Resultado: ese departamento queda con **dos versiones**, la anterior cerrada y la nueva vigente.

```sql
SELECT departamento_sk, departamento_id, departamento_nombre, fecha_inicio, fecha_fin, es_vigente
FROM agro.silver.dim_departamento_scd2
WHERE departamento_id IN (SELECT departamento_id FROM agro.silver.dim_departamento_scd2
                          GROUP BY departamento_id HAVING count(*) > 1)
ORDER BY departamento_id, fecha_inicio;
```

**Consulta "como era en una fecha":** `WHERE DATE'2026-11-28' BETWEEN fecha_inicio AND fecha_fin`.

---

## 12. Dashboard (Power BI)

| Hoja | Pregunta | Indicadores principales |
|---|---|---|
| 1 · Riesgo 2026/27 | ¿Dónde se espera perder rinde? | Departamentos por nivel de riesgo, pérdida estimada (tn), mapa, top 10 de caída vs tendencia |
| 2 · Producción histórica | ¿Cómo evolucionó y qué campañas sufrieron más? | Producción y rinde de la última campaña, variación interanual, peor campaña, % de superficie perdida |
| 3 · Desempeño del modelo | ¿Le gana a la tendencia? ¿Anticipa sequías? | MAE modelo vs tendencia, % de la caída de la sequía anticipada, backtest |

**Cómo se calculan los indicadores principales:**

- **Rinde (kg/ha):** `producción × 1000 ÷ superficie cosechada`, ponderado. Nunca se suma ni se promedia el rinde entre departamentos o provincias.
- **% de superficie perdida:** `1 − cosechada ÷ sembrada`.
- **Nivel de riesgo:** según la caída del rinde estimado contra la tendencia.
- **Pérdida estimada (tn):** suma solo de los departamentos con pérdida (los que se espera que rindan por encima de la tendencia no compensan).
- **MAE:** error absoluto medio en kg/ha, ponderado por superficie cosechada.
- **Caída anticipada:** `(tendencia − modelo) ÷ (tendencia − real)` en la campaña 2022/23.

**Resultado 2026/27 (soja):** 169 departamentos evaluados, 5 en riesgo alto, 12 medio y 152 bajo.

---

## 13. Decisiones técnicas principales

| Decisión | Por qué |
|---|---|
| Descarga local + ZIP | La Free Edition bloquea la salida a internet. El script es reanudable y escribe de forma atómica. |
| Auto Loader `availableNow` | Ingesta incremental e idempotente, con costo cero cuando no hay archivos nuevos. |
| Conformidad de departamentos en 3 pasos | Los nombres del MAGyP y de Georef no coinciden; así no se pierden filas en silencio. |
| Tendencia = mediana de 5 campañas | La media se distorsiona con las sequías; la mediana es más estable como línea base. |
| Validación temporal + `backtest_rinde` | Evita la fuga de información: el modelo se evalúa solo con campañas que no vio. |
| Metric views + vistas `rpt_` | Las métricas se definen una sola vez; Power BI consume vistas simples. |
| Disparador por llegada de archivos | El pipeline corre solo cuando hay datos nuevos, sin horarios fijos. |

---

## 14. Limitaciones y mejoras

- La **descarga de APIs es manual** por la restricción de red de la Free Edition. En un workspace pago, el Bronze podría leer las APIs directamente (`modo_ingesta = api`).
- El modelo mejora a la tendencia, pero por poco en años normales. Su valor está en los **años extremos**.
- Las últimas campañas del MAGyP son **provisorias** y pueden cambiar (de ahí el Change Data Feed).
- **Mejoras posibles:**
  - sumar índices satelitales (NDVI) y pronósticos climáticos estacionales;
  - extender a más provincias y cultivos;
  - publicar el informe en el servicio de Power BI con actualización programada.
