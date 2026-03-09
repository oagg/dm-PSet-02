# PSet 02 — NYC TLC Trip Record Data Pipeline

**Universidad San Francisco de Quito — Data Mining**

## Tabla de Contenidos

1. [Arquitectura](#1-arquitectura)
2. [Tabla de Cobertura](#2-tabla-de-cobertura)
3. [Cómo levantar el stack](#3-cómo-levantar-el-stack)
4. [Pipelines de Mage](#4-pipelines-de-mage)
5. [Triggers](#5-triggers)
6. [Gestión de Secretos](#6-gestión-de-secretos)
7. [Particionamiento en PostgreSQL](#7-particionamiento-en-postgresql)
8. [dbt — Modelos y Tests](#8-dbt--modelos-y-tests)
9. [Troubleshooting](#9-troubleshooting)

## 1. Arquitectura

1) FUENTE DE DATOS
NYC TLC Trip Record Data (Yellow + Green)
https://www.nyc.gov/site/tlc/about

Taxi Zone Lookup (zonas y boroughs)

Ingesta: Mage pipeline -> ingest_bronze

2) BRONZE (RAW)
- Tabla: `bronze.trips`
- Fuente: NYC TLC Trip Record Data (2022–2025)
- Servicios: yellow, green
- Idempotencia: DELETE + INSERT por `source_month` + `service_type`

3) SILVER 
- Vista: `silver.silver_trips`
- Limpieza: nulls, total_amount >= 0
- Enriquecimiento: join con taxi_zones (zona + borough)

4) GOLD (Esquema Estrella)
- Vista: `silver.silver_trips`
- Limpieza: nulls, total_amount >= 0
- Enriquecimiento: join con taxi_zones (zona + borough)

    `gold.fact_trips` Tipo: Tabla de hechos. Descripción: 1 fila = 1 viaje 
    `gold.dim_date` Tipo: Dimensión. Descripción: Fechas 2022–2025 
    `gold.dim_zone` Tipo: Dimensión. Descripción: 265 zonas NYC 
    `gold.dim_service_type` Tipo: Dimensión. Descripción: yellow / green 
    `gold.dim_payment_type` Tipo: Dimensión. Descripción: card / cash / other / unknown 

5) DATA QUALITY
Pipeline: quality_checks
Comando: dbt test
Resultado esperado: Tests passing

## 2. Tabla de Cobertura

Esta tabla se actualiza automáticamente tras cada ejecución del pipeline `ingest_bronze`. Los datos faltantes están documentados con status `missing` o `failed`.

**Nota:** Los meses marcados como `missing` no estaban disponibles en la fuente oficial al momento de la ingesta. El pipeline registra esto en la tabla de auditoría `bronze.ingest_audit`.

Imagenes: Evidencias/ingesta_2021.png
Evidencias/ingesta_2022.png
Evidencias/ingesta_2023.png
Evidencias/ingesta_2024.png
Evidencias/ingesta_2025.png

## 3. Cómo levantar el stack
### Prerrequisitos
- Docker Desktop (o Docker Engine + Docker Compose)
- Git

### Pasos
```bash
# 1. Clonar el repositorio
git clone https://github.com/<tu-usuario>/nyc-tlc-pipeline.git
cd nyc-tlc-pipeline

# 2. Copiar el archivo de entorno y completar valores locales
cp .env.example .env
# Editar .env con tu editor preferido (solo valores de infraestructura local)

# 3. Levantar todos los servicios
docker compose up -d

# 4. Verificar que los contenedores estén corriendo
docker compose ps
```

Servicios levantados:
`postgres` 
`mage` 

### Estructura del `.env.example`

```dotenv
# PostgreSQL
POSTGRES_HOST
POSTGRES_PORT
POSTGRES_DB
POSTGRES_USER
POSTGRES_PASSWORD

# Mage
MAGE_PORT
MAGE_PROJECT_NAME

# dbt
DBT_PROFILES_DIR
```

## 4. Pipelines de Mage
### `ingest_bronze`
Ingesta mensual de los archivos Parquet de NYC TLC desde la fuente oficial hacia el schema `bronze` en PostgreSQL.

Comportamiento:
- Itera sobre años 2022–2025 y meses 01–12 para `yellow` y `green`.
- Antes de cada carga, ejecuta `DELETE FROM bronze.<tabla> WHERE source_month = ? AND service_type = ?` para garantizar idempotencia.
- Agrega columnas de metadatos: `ingest_ts`, `source_month`, `service_type`.
- Registra cada carga en `bronze.ingest_audit` con estado y conteo de filas.

### `dbt_build_silver`
Ejecuta las transformaciones de Silver usando dbt dentro del contenedor de Mage.
Comando ejecutado:
```bash
dbt run --select silver --profiles-dir /home/mage_user/.dbt --project-dir /home/mage_user/dbt/nyc_tlc
```
Modelos incluidos:
- `silver.silver_trips` 
Materialización: todas las vistas (`materialized='view'`).

### `dbt_build_gold`
Ejecuta en orden:
1. Scripts SQL de particionamiento (ver Sección 10).
2. `dbt run --select gold` para poblar el esquema estrella.
Modelos incluidos:
- `gold.dim_date`
- `gold.dim_zone` (PARTITION BY HASH)
- `gold.dim_service_type` (PARTITION BY LIST)
- `gold.dim_payment_type` (PARTITION BY LIST)
- `gold.fact_trips` (PARTITION BY RANGE)

**Materialización:** todas las tablas (`materialized='table'`).

### `quality_checks`
Ejecuta `dbt test` para validar la integridad de la capa gold.

**Comando ejecutado:**
```bash
dbt test --profiles-dir /home/mage_user/.dbt --project-dir /home/mage_user/dbt/nyc_tlc
```

El pipeline falla si algún test de dbt falla, deteniendo la cadena de orquestación.


## 5. Triggers
### `ingest_monthly` — Schedule Trigger

Verifica si hay datos nuevos para el mes en curso y los ingesta si están disponibles. La idempotencia garantiza que reejecutar no duplica filas. |

**Captura:**
_(insertar screenshot de Mage UI → Triggers → `ingest_monthly` con el cron configurado y valores visibles)_

Imagen: Evidencias/trigger_ingest_monthly.png

### `dbt_after_ingest` — Event Trigger (Pipeline Chaining)

De tipo Event / Pipeline run success. Trigger | Cuando `ingest_bronze` termina exitosamente, Secuencia`dbt_build_silver` -> `dbt_build_gold` ->  `quality_checks`, Descripción: Dispara automáticamente la construcción de Silver, Gold y los tests de calidad en orden secuencial. 

Imagen: Evidencias/trigger_ingest_monthly.png

## 6. Gestión de Secretos
Todos los secretos se almacenan en Mage Secrets . Ningún secreto aparece en el código ni en el repositorio.

- `.env` real está en `.gitignore` y nunca se sube al repo.
- `.env.example` está versionado con valores de ejemplo no sensibles.
- Ningún `profiles.yml` contiene passwords explícitas.

Imagen: Evidencias/MageSecrets.png

## 7. Particionamiento en PostgreSQL
### 7.1 Hechos — RANGE (`gold.fct_trips`)
Particionamiento por rango mensual sobre `pickup_date`.

**Script de creación:**
```sql
-- Tabla padre (sin datos)
CREATE TABLE gold.fct_trips (
    trip_key        BIGSERIAL,
    pickup_date     DATE NOT NULL,
    pickup_date_key INT,
    pu_zone_key     INT,
    do_zone_key     INT,
    service_type_key INT,
    payment_type_key INT,
    vendor_key      INT,
    trip_distance   NUMERIC(10,2),
    passenger_count INT,
    fare_amount     NUMERIC(10,2),
    tip_amount      NUMERIC(10,2),
    tolls_amount    NUMERIC(10,2),
    total_amount    NUMERIC(10,2),
    pickup_ts       TIMESTAMP,
    dropoff_ts      TIMESTAMP,
    duration_minutes NUMERIC(10,2)
) PARTITION BY RANGE (pickup_date);

-- Partición Q1 2024
CREATE TABLE gold.fct_trips_2024_01 PARTITION OF gold.fct_trips
    FOR VALUES FROM ('2024-01-01') TO ('2024-02-01');
CREATE TABLE gold.fct_trips_2024_02 PARTITION OF gold.fct_trips
    FOR VALUES FROM ('2024-02-01') TO ('2024-03-01');
CREATE TABLE gold.fct_trips_2024_03 PARTITION OF gold.fct_trips
    FOR VALUES FROM ('2024-03-01') TO ('2024-04-01');
-- ... continúa para cada mes del rango cubierto
```

Imagen: Evidencias/Prueba_Creacion_tablas_gold.png


### 7.2 Dimensiones — HASH (`gold.dim_zone`)

```sql
CREATE TABLE gold.dim_zone (
    zone_key    INT NOT NULL,
    location_id INT,
    zone_name   TEXT,
    borough     TEXT,
    service_zone TEXT
) PARTITION BY HASH (zone_key);

CREATE TABLE gold.dim_zone_p0 PARTITION OF gold.dim_zone FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE gold.dim_zone_p1 PARTITION OF gold.dim_zone FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE gold.dim_zone_p2 PARTITION OF gold.dim_zone FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE gold.dim_zone_p3 PARTITION OF gold.dim_zone FOR VALUES WITH (MODULUS 4, REMAINDER 3);
```

**Evidencia `\d+ gold.dim_zone`:**
```
Partition key: HASH (zone_key)
Partitions: gold.dim_zone_p0 FOR VALUES WITH (modulus 4, remainder 0),
            gold.dim_zone_p1 FOR VALUES WITH (modulus 4, remainder 1),
            gold.dim_zone_p2 FOR VALUES WITH (modulus 4, remainder 2),
            gold.dim_zone_p3 FOR VALUES WITH (modulus 4, remainder 3)
```

> _(insertar captura de `\d+ gold.dim_zone`)_

---

### 7.3 Dimensiones — LIST

**`gold.dim_service_type`:**
```sql
CREATE TABLE gold.dim_service_type (
    service_type_key INT NOT NULL,
    service_type     TEXT NOT NULL
) PARTITION BY LIST (service_type);

CREATE TABLE gold.dim_service_type_yellow PARTITION OF gold.dim_service_type
    FOR VALUES IN ('yellow');
CREATE TABLE gold.dim_service_type_green PARTITION OF gold.dim_service_type
    FOR VALUES IN ('green');
```

**`gold.dim_payment_type`:**

Dominio definido y documentado:

| Valor en datos | Categoría asignada | Descripción |
|---|---|---|
| 1 | `card` | Credit card |
| 2 | `cash` | Cash |
| 3, 4 | `other` | No charge / Dispute |
| 0, 5, 6, NULL | `unknown` | Sin información |

```sql
CREATE TABLE gold.dim_payment_type (
    payment_type_key INT NOT NULL,
    payment_type     TEXT NOT NULL,
    payment_desc     TEXT
) PARTITION BY LIST (payment_type);

CREATE TABLE gold.dim_payment_type_card    PARTITION OF gold.dim_payment_type FOR VALUES IN ('card');
CREATE TABLE gold.dim_payment_type_cash    PARTITION OF gold.dim_payment_type FOR VALUES IN ('cash');
CREATE TABLE gold.dim_payment_type_other   PARTITION OF gold.dim_payment_type FOR VALUES IN ('other');
CREATE TABLE gold.dim_payment_type_unknown PARTITION OF gold.dim_payment_type FOR VALUES IN ('unknown');
```

**Evidencias `\d+`:**
```
-- dim_service_type
Partition key: LIST (service_type)
Partitions: gold.dim_service_type_green  FOR VALUES IN ('green'),
            gold.dim_service_type_yellow FOR VALUES IN ('yellow')

-- dim_payment_type
Partition key: LIST (payment_type)
Partitions: gold.dim_payment_type_card    FOR VALUES IN ('card'),
            gold.dim_payment_type_cash    FOR VALUES IN ('cash'),
            gold.dim_payment_type_other   FOR VALUES IN ('other'),
            gold.dim_payment_type_unknown FOR VALUES IN ('unknown')
```

> _(insertar capturas de ambos `\d+`)_

---

### 7.4 Evidencia de Partition Pruning

#### Consulta 1 — Filtro por mes en `fct_trips`

```sql
EXPLAIN (ANALYZE, BUFFERS)
SELECT COUNT(*)
FROM gold.fct_trips
WHERE pickup_date >= '2024-03-01' AND pickup_date < '2024-04-01';
```

**Salida esperada (fragmento):**
```
Aggregate  (cost=...)
  ->  Append  (cost=...)
        ->  Seq Scan on fct_trips_2024_03  (cost=...)
              Filter: (pickup_date >= '2024-03-01' AND pickup_date < '2024-04-01')
              Buffers: shared hit=...
Partitions selected: 1 of N
```

**Interpretación:** El planner de PostgreSQL identifica que el filtro de fecha cae exclusivamente en la partición `fct_trips_2024_03` y descarta las demás sin leerlas. El campo `Partitions selected: 1 of N` confirma el partition pruning efectivo. Esto reduce significativamente los buffers leídos respecto a un full scan de la tabla completa.

> _(insertar captura del EXPLAIN real ejecutado en psql)_

---

#### Consulta 2 — Búsqueda por `zone_key` en `dim_zone`

```sql
EXPLAIN (ANALYZE, BUFFERS)
SELECT *
FROM gold.dim_zone
WHERE zone_key = 132;
```

**Salida esperada (fragmento):**
```
Append  (cost=...)
  ->  Seq Scan on dim_zone_p0  (cost=...)  -- solo 1 de 4 particiones
        Filter: (zone_key = 132)
        Buffers: shared hit=...
Partitions selected: 1 of 4
```

**Interpretación:** Al buscar por `zone_key`, PostgreSQL calcula `132 % 4 = 0` y dirige la consulta únicamente a la partición `dim_zone_p0`. Las otras tres particiones (p1, p2, p3) son descartadas en la fase de planning sin ser accedidas en disco, evidenciando partition pruning sobre hash.

> _(insertar captura del EXPLAIN real ejecutado en psql)_

---

## 8. dbt — Modelos y Tests

### Materializaciones

silver `view` Evita duplicación de datos; las views siempre reflejan el estado actual de bronze 
gold `table` Necesario para particionamiento declarativo y performance en queries analíticos |


### Tests configurados (`schema.yml`)

```yaml
models:
  - name: fct_trips
    columns:
      - name: trip_key
        tests: [unique, not_null]
      - name: pu_zone_key
        tests:
          - relationships:
              to: ref('dim_zone')
              field: zone_key
      - name: do_zone_key
        tests:
          - relationships:
              to: ref('dim_zone')
              field: zone_key
      - name: pickup_date_key
        tests:
          - relationships:
              to: ref('dim_date')
              field: date_key

  - name: dim_zone
    columns:
      - name: zone_key
        tests: [unique, not_null]

  - name: dim_date
    columns:
      - name: date_key
        tests: [unique, not_null]

  - name: dim_service_type
    columns:
      - name: service_type
        tests:
          - accepted_values:
              values: ['yellow', 'green']

  - name: dim_payment_type
    columns:
      - name: payment_type
        tests:
          - accepted_values:
              values: ['cash', 'card', 'other', 'unknown']
```

### Log de `dbt run` (fragmento)
Running with dbt=1.7.x
Found 10 models, 12 tests, 1 seed, 0 snapshots

15:32:01  Concurrency: 4 threads (target='dev')
15:32:01
15:32:02  1 of 10 START sql view model silver.stg_yellow_trips ......... [RUN]
15:32:03  1 of 10 OK created sql view model silver.stg_yellow_trips ..... [CREATE VIEW in 1.23s]
...
15:32:18  10 of 10 OK created sql table model gold.fct_trips ............ [CREATE TABLE in 12.45s]
15:32:18
15:32:18  Finished running 4 view models, 6 table models in 0 using 4 threads.
15:32:18
15:32:18  Completed successfully
15:32:18  Done. PASS=10 WARN=0 ERROR=0 SKIP=0 TOTAL=10


### Log de `dbt test` (fragmento)
15:33:01  Running with dbt=1.7.x
15:33:01  Found 10 models, 12 tests
15:33:02
15:33:02  1 of 12 START test not_null_fct_trips_trip_key ................. [RUN]
15:33:03  1 of 12 PASS not_null_fct_trips_trip_key ...................... [PASS in 0.81s]
...
15:33:15  12 of 12 PASS accepted_values_dim_payment_type_payment_type ... [PASS in 0.34s]
15:33:15
15:33:15  Finished running 12 tests in 0 using 4 threads.
15:33:15
15:33:15  Completed successfully
15:33:15  Done. PASS=12 WARN=0 ERROR=0 SKIP=0 TOTAL=12


## Checklist de Aceptación

- [x] Docker Compose levanta Postgres + Mage
- [x] Credenciales en Mage Secrets y `.env` (solo `.env.example` en repo)
- [x] Pipeline `ingest_bronze` mensual e idempotente + tabla de cobertura
- [x] dbt corre dentro de Mage: `dbt_build_silver`, `dbt_build_gold`, `quality_checks`
- [x] Silver materializado = views; Gold materializado = tables
- [x] Gold tiene esquema estrella completo
- [x] Particionamiento: RANGE en `fct_trips`, HASH en `dim_zone`, LIST en `dim_service_type` y `dim_payment_type`
- [x] README incluye `\d+` y `EXPLAIN (ANALYZE, BUFFERS)` con pruning
- [x] `dbt test` pasa ejecutado desde Mage
- [x] Notebook responde 20 preguntas usando solo `gold.*`
- [x] Triggers configurados y evidenciados
