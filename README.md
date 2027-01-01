# NYC TLC Data Pipeline — PSet 02

Proyecto de ingeniería de datos de **Omar Andrés Gordillo García**, Universidad San Francisco de Quito. Procesa viajes Yellow y Green de NYC TLC con Python, PostgreSQL, dbt, Mage y Docker, y responde 20 preguntas de negocio sobre la capa Gold.

```mermaid
flowchart LR
    TLC[NYC TLC Parquet] --> B[(Bronze: viajes y auditoría)]
    B --> S[Silver: limpieza]
    Z[Taxi Zone Lookup] --> G[Gold: esquema estrella]
    S --> G
    G --> T[Pruebas dbt]
    T --> N[Notebook: 20 análisis]
    M[Mage: pipeline nyc_tlc] -. orquesta .-> B
    M -. orquesta .-> S
    M -. orquesta .-> G
    M -. orquesta .-> T
```

[Ver análisis ejecutado con enero de 2024](reports/january-2024.ipynb) · [Validación técnica](reports/VALIDATION.md)

## Inicio rápido

Requisitos: Git, Docker Engine/Desktop en ejecución y Docker Compose v2. La primera construcción descarga Mage y sus dependencias. La carga real de un mes Yellow puede contener millones de viajes; reserve espacio para Bronze, Gold, temporales y Parquet descargados.

```bash
git clone https://github.com/oagg/dm-PSet-02.git
cd dm-PSet-02
cp .env.example .env
# Cambie POSTGRES_PASSWORD en .env antes de iniciar.
docker compose up -d --build
docker compose ps
```

Mage: [http://localhost:6789](http://localhost:6789). PostgreSQL se expone únicamente en `127.0.0.1:5434`. Entre contenedores se usa `postgres:5432`; no cambie ese puerto interno por el del host.

La configuración inicial procesa **enero de 2024, Yellow y Green**. Para ejecutar toda la cadena desde terminal:

```bash
docker compose exec -T mage python -m pipeline.run
```

Para ejecutar el DAG guardado a través de Mage desde terminal: `docker compose exec -T mage /usr/local/bin/python scripts/run_mage.py`.

También puede abrir el pipeline **`nyc_tlc`** en Mage y ejecutarlo. Sus cuatro bloques tienen dependencias explícitas: `ingest_trips → build_silver → build_gold → check_quality`. Un error detiene las etapas siguientes. No se depende de los antiguos triggers de eventos ni de bloques inexistentes.

Las variables del pipeline en Mage permiten sobrescribir `start_month`, `end_month`, `services` y `rolling_month`. La CLI usa las variables de `.env`. Para un backfill, ajuste `START_MONTH=2022-01`, `END_MONTH=2025-12` y vuelva a crear el servicio con `docker compose up -d`. Empiece por uno o dos meses antes de cargar todo el período.

## Estructura y comportamiento

- `pipeline/`: descarga por streaming, lectura Parquet por lotes, carga y ejecución de dbt. Mage llama a estos mismos módulos en un entorno Python aislado.
- `mage_project/`: cuatro bloques y un pipeline con dependencias verificables.
- `sql/init_schemas.sql`: esquemas, tabla Bronze e historial de auditoría. Se aplica también al iniciar la ingesta.
- `.dbt/profiles.yml`: único perfil; toma las credenciales del entorno.
- `dbt_project/taxi_project/`: seed de zonas, vista Silver, cinco modelos Gold, materialización y tests.
- `data_analysis.ipynb`: veinte consultas sobre `gold.*`, con cobertura visible al inicio.
- `tests/`: archivos TLC sintéticos generados durante las pruebas y verificaciones de integración.
- `reports/`: evidencia actual; `docs/historical-evidence/`: capturas antiguas, que incluyen intentos fallidos y no acreditan esta versión.

### Bronze y cargas repetibles

`bronze.trips` conserva los campos necesarios de origen, incluida hora de llegada, distancia, tarifa, propina y tipo de pago. Cada fila mantiene `source_month`, `service_type`, `source_row` e `ingest_ts`. El identificador físico de fila del Parquet permite conservar dos viajes con los mismos atributos sin confundirlos con una recarga.

Cada par mes/servicio se reemplaza en **una sola transacción**: bloqueo de concurrencia, eliminación, todos los lotes COPY y comprobación de conteo. Si un lote falla, se revierte el reemplazo y se conserva la versión anterior. `BATCH_SIZE` limita las filas materializadas en memoria; el Parquet se descarga a un archivo temporal que se elimina al terminar.

`bronze.ingest_audit` registra cada intento con `run_id`, mes, servicio, estado (`loaded`, `missing`, `failed`), filas y fecha. Un HTTP 404 se distingue de errores de red o procesamiento. Por defecto, cualquier mes ausente o fallido detiene la ejecución; `ALLOW_MISSING_MONTHS=true` permite continuar únicamente ante 404 y conserva ese estado en la auditoría.

```sql
SELECT source_month, service_type, status, row_count, finished_at
FROM bronze.ingest_audit ORDER BY audit_id DESC;
```

### Silver y Gold

Silver excluye viajes con fechas inválidas, fecha de recogida fuera del mes del archivo, ubicaciones nulas y montos/distancias negativos. Calcula duración e identidad de viaje. Gold contiene:

| Modelo | Contenido | Almacenamiento |
|---|---|---|
| `silver.silver_trips` | Viajes limpios | Vista |
| `gold.fct_trips` | Un registro por viaje limpio | RANGE mensual por `pickup_date` |
| `gold.dim_date` | Fechas presentes en la cobertura limpia; nombres sin espacios de relleno | Tabla |
| `gold.dim_zone` | 265 zonas del seed TLC | HASH por `zone_key`, 4 particiones |
| `gold.dim_service_type` | Green y Yellow | LIST por servicio |
| `gold.dim_payment_type` | Códigos de pago, incluido desconocido | LIST por categoría |

La materialización `partitioned_table` crea y carga los padres y particiones dentro de una transacción por modelo. Reconstruye Gold completo en cada ejecución; no es una implementación incremental de Gold. El rango mensual se deriva de los datos cargados. Los tests comprueban que los padres sigan particionados después de una reconstrucción.

El `trip_key` es único, pero no se eliminan viajes legítimos con atributos repetidos. Los tests de cobertura exigen que todo viaje Silver alcance Gold. Se verifican claves no nulas/únicas, relaciones con dimensiones y dominios de servicio/pago.

```bash
# Verificar claves de partición y ejecutar planes reales:
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < sql/verify_partitions.sql
```

Los planes se interpretan a partir de la salida real. HASH no asigna una zona usando simplemente `zone_key % 4`; PostgreSQL utiliza su función de hash.

## Ejecutar los análisis

```bash
docker compose exec -T mage python scripts/execute_notebook.py
```

El resultado se guarda en `reports/data_analysis.executed.ipynb`. El notebook exige una base con viajes de 2024 y muestra los meses/servicios disponibles. Una carga de enero no demuestra estacionalidad anual. No hay conclusiones numéricas precargadas sin evidencia. El porcentaje de propina usa tarjeta; la comparación de efectivo muestra las propinas no observadas como ausentes, no como cero.

Para usar Jupyter desde el host, cree un entorno Python 3.10/3.11, instale `requirements.lock.txt`, exporte las variables de `.env` y sobrescriba `POSTGRES_HOST=localhost`, `POSTGRES_PORT=5434`. Registre el kernel con `python -m ipykernel install --user --name pipeline`. Nunca escriba credenciales en el notebook.

## Programación mensual

El helper crea o actualiza una programación **inactiva** por defecto. Se almacena en el estado persistente de Mage:

```bash
docker compose exec -T mage /usr/local/bin/python scripts/configure_schedule.py
# Activar explícitamente: día 15, 06:00 UTC (01:00 en Guayaquil).
docker compose exec -T mage /usr/local/bin/python scripts/configure_schedule.py --enable
# Desactivar conservando la definición:
docker compose exec -T mage /usr/local/bin/python scripts/configure_schedule.py
```

La programación carga el mes calendario anterior mediante `rolling_month=true`, después ejecuta Silver, Gold y tests en orden. TLC publica con retraso: un archivo puede no estar disponible en esa fecha. El fallo queda auditado y se debe reejecutar cuando se publique; no se inventa cobertura. Para otra fecha, use `--cron '0 6 25 * *'` o ajuste el trigger en Mage.

## Validación y CI

Ejecute integración **solo en una base desechable**: las pruebas cargan datos sintéticos de enero y febrero de 2024.

```bash
# En un stack de pruebas separado, con puertos libres:
docker compose exec -T -e TEST_DATABASE=true mage python -m pytest -q
docker compose exec -T mage python scripts/execute_notebook.py --synthetic --output reports/synthetic-smoke.ipynb
```

La suite verifica recarga sin duplicación, rollback después de un fallo entre lotes, auditoría, archivos ausentes, filtrado, identidad de viajes y reconstrucción de particiones. Ejecuta `dbt test` contra PostgreSQL. GitHub Actions construye el stack y repite la integración y las veinte consultas. Consulte [el informe de validación](reports/VALIDATION.md) para distinguir comprobaciones sintéticas de ejecuciones reales.

## Configuración y operación

- `.env` contiene secretos locales y está excluido de Git. La imagen no incorpora credenciales.
- Las dependencias de la aplicación están congeladas en `requirements.lock.txt`; `requirements.txt` enumera las dependencias directas. Se mantienen separadas de las de Mage.
- PostgreSQL y el estado de Mage usan volúmenes persistentes. `docker compose down` detiene servicios sin borrar esos datos.
- Para cambiar los puertos del host, ajuste `POSTGRES_HOST_PORT` y `MAGE_PORT` en `.env` y recree los servicios.
- El esquema antiguo de siete columnas no contiene toda la información del análisis. Use un stack/base nuevo para esta versión y vuelva a ingerir los archivos; no apunte esta versión directamente a una base antigua sin migrarla. No hay borrado automático de bases existentes.
- Si falla una carga, revise `bronze.ingest_audit`, logs de Mage y la disponibilidad del archivo. Las etapas dbt pueden ejecutarse por separado con `python -m pipeline.run --stage silver`, `--stage gold` y `--stage quality` dentro del contenedor.

## Fuentes

- [NYC TLC Trip Record Data y diccionarios](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
- [Taxi Zone Lookup Table](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv), incluido como seed para reproducibilidad.
- [PostgreSQL: particionamiento declarativo](https://www.postgresql.org/docs/17/ddl-partitioning.html).

Las capturas históricas se conservan como contexto del trabajo académico. La captura de configuración de secretos y los artefactos generados de Mage/dbt se excluyen de la versión corregida.
