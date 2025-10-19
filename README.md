# Data Mining / Proyecto 03 – NYC Taxi Trips (OBT Model)

## Descripción  
En este proyecto se implementa un **pipeline de datos analíticos** usando **Apache Spark** en Jupyter para procesar datos históricos de viajes de taxi (Yellow y Green) de NYC desde 2015 hasta 2025, construyendo un modelo **One Big Table (OBT)** en Snowflake.

Este proyecto utiliza:
- **Docker Compose** con Jupyter + Spark
- **Ingesta masiva por chunks** con idempotencia
- **Modelo OBT desnormalizado** para análisis directo
- **20 preguntas de negocio** respondidas con SQL en Snowflake


## Arquitectura
[Ver diagrama de arquitectura ](https://viewer.diagrams.net/?tags=%7B%7D&lightbox=1&highlight=0000ff&edit=_blank&layers=1&nav=1&title=Diagrama%20sin%20t%C3%ADtulo.drawio&dark=auto#R%3Cmxfile%3E%3Cdiagram%20name%3D%22P%C3%A1gina-1%22%20id%3D%22T4IlieL07nyRu2Q3WC1O%22%3E7Vxtd6I6EP41nrP7wXsQ8aUfUWnXe1v1VHq73S%2BeCFGzjYSFWHV%2F%2FZ1AUBBs9VZdabXnFJjM5GUm88yYBAvl5nRx4yF3csdsTAuqYi8K5VZBVetVBf4LwjIkVOqVkDD2iB2SSmtCn%2FzGkijlxjNiYz%2FByBmjnLhJosUcB1s8QUOex%2BZJthGjyVZdNMYpQt9CNE19JDafyGGptTX9GybjSdRyqXoVlkxRxCxH4k%2BQzeYxUtkolJseYzy8my6amArdRXoJ5a63lK465mGH7yLQGt18%2F4EXNWMxvXkYLR4n6uC5qEpr%2BHwZjRjboAD5yDw%2BYWPmIGqsqQ2PzRwbi2oVeFrz3DLmArEExJ%2BY86W0JppxBqQJn1JZGrYpGto6Fkny2cyz8CsDKK00CTMQsynm3hLkPEwRJy%2FJ%2BpGcC%2BMV30q0xwi0rCpy2mplaTQ5a9WakqyCI2%2BMuZRaKx1uYt1YkwJT7GEW2eEXRGdyCAW1SkE1jSHcjMVN5wmqVlqII7j0AzX5ERO0ueKLaDZ5iUjFNz6xamJSGRX1kPdrhoXerglNNP%2B63BOoAFxBVUy0IHBRlVKlCJfKzjXceBg776lACv5gzvZ%2BbzjGfEI47rsomI9zQLvkpEa%2BGwLQiCyEczRGhNImo8wLxMujEa5aFtB97rFnHCuxa1dDRVk1%2BYI9jheve0Z6xksBVUvO3Lp8nK%2FBq6RJp5%2FEgSsiZjlJYnrvO5fV1Fzu3rdvjA7oGU2FDp2h72bpG5TAkyrOskBSmw7Yc0P1koQoGTvwaIEiMdAbQs0EgF6XBVNi2xnwNmIOj%2BCwdAQDVdIGimJm3D5l5VjmqeU8AmhHiQCVTTPVTxsBtK0RIAPXht4m5U38u4heRC%2BiZyv6EVKPrNxjFe7isW1FPHhwq6RQtHffbRp9%2Fa5tdMzuZ0k5quWkYf50zlFLmaXFrGdQkao0YeyIOOL%2B7G2jHMI2FXXDaarphF05pXGuLpnHRfQi%2BllFP0LmsVpkjoGoVssAUW1zXe9gKBqtX8djnNE3251Pk3Rs2qSStslJk45SOWWRfqf7eH2r%2F2OIlVTd1Bt63zhT8xwk1UhapKpkrA1WMtYGj2eSdH6eUn9SDW%2FA0UG0VEloqVzKSMiqGVqqacfS0va1IN9FTkJd1V8zsZ%2FUEJO2KOeaDhwUjyToS4YI8P%2BeuUseZN63aFgQW0hQpOig4QkWGwuguOdYqAgbzAgz7%2BnDW%2FsRO%2B9KvKcTPeaJ5b86fELOlWZO0awGfyGn1Ljy0N4xQn8gfKpveF5tN3w6nufVt3rejL7P7lE9lGxS3MyKp8gbE1mp4i4CfkXE7OIL8giCqzObYo9YIYvDvCmiGVwY%2BdBBH%2B7fYEQU7O8gLjbfMxl98hsXkf1z5vOII5hBUTl8n3eIMw7L5A5AVMbcYE6JOraxjDDiMw8Xfcw58GzrRdBdTpizEyNcXeYTwf%2BWnqbsJ9k2cu5hbk3SpZQ4uBjNzEzREZoSugwLdWiJbkwOxaLI9xOWd0vbZ88wIiilQQwuhhl8GXNqiKznceDGRStEAdEt7iHHj7w26NK6jIqhFW1AqC%2FeePgFooXYhI4uX8OrKAmiqHiI33z9mukKYDTsi23snPZ%2F4Ibb4Pm1gIfmfxF36QxfGwHQ3AxaGsAukHaBtENAmppfh8KORwASLDIl0CbL70CW%2Be36zCEj8EgLHOMCbhdwOzNwK%2BfXsSzmgEZnlvCs3A4iv%2BpnQ37BswuenRmeafl1qBdEiR3kCa%2BfoD7rQeRX%2FTlOMfHChQYuKeYFks8Rkiv5dSwb5Xk9MLc9Rw6iS5%2F4BwQzIIqtko%2B%2Bd1WO3vKTe1da1hHL8im31tPH%2BDqM4yFjzyEcflRLbO7faxmnHE77gk3Wy3xndsihqqWVVIoOUSWOaqtHU1P6wFSEIVtPOaQRrN%2F8ZtzpIUTe648xFNrn5EK63t2OKPzfQwrp9kw0pDLNOkyFkUQcjDfTzSfj9rb7ODD17%2B3%2Bjhnqzb1hdPaS0B9abXMQNrWXSNDUjhKiQ4Mf3Y6xa69a7btBT3%2B6MzrmwHzqGXuI3eumMWh2W%2FvI%2FGt0Wt37PQTM%2B3Zvn449dNrXbaMVyL2ug40A%2FQePnMizEicMFRvvRdQyUPC0oUI9%2F1BRv9oxVJSOp6b0Sc53hgq9o98%2Bme1m3FWOGjByHSe6DTMCFuVL1xHnBBtkXBBv40Nvvu4IUataBs1bQ%2B%2BIusKVOI7t1%2Bv41JClJbzxKusMb3RiNeGNx0vcqilv%2FGaaPaDYbO5QhuyP%2B2Uj9TshpQxznPTtLTV9ZNF32HxE0TMurH4mB9T3YW1S0UrJL4DVo0V1eFz%2Ffk%2F45v%2F6R5DKxn8%3D%3C%2Fdiagram%3E%3C%2Fmxfile%3E)

### Flujo de datos:
1. **Ingesta RAW** → Descarga Parquet por mes/año → `RAW.YELLOW_TAXIS` + `RAW.GREEN_TAXIS`
2. **Enriquecimiento** → Carga catálogos → Unifica Y+G con JOINs → `RAW.UNIFIED_TRIPS`
3. **OBT Construction** → Agrega derivadas + temporales → `ANALYTICS.OBT_TRIPS`
4. **Validación** → Limpia anomalías → `ANALYTICS.OBT_TRIPS_CLEAN` (opcional)
5. **Análisis** → 20 queries SQL sobre OBT

---

## Cobertura de datos

### Período cubierto
- **Años:** 2015 - 2025
- **Servicios:** Yellow Taxi, Green Taxi
- **Formato origen:** Parquet (NYC TLC oficial)

### Matriz de cobertura

Se hicieron dos tablas de auditoría para ver el estado de carga de cada mes:

**Archivo completo con detalle por año, mes y servicio:**  
[yellow_audit.csv](data/audit_yellow.csv)
[green_audit.csv](data/audit_green.csv)

## Estrategia de backfill & idempotencia  
Durante el proceso se identificó que el volumen total de datos superaba los 700 millones de registros, lo que generaba problemas de performance y timeouts al intentar cargas masivas de una sola vez. Después de varias pruebas se adoptó una estrategia de carga incremental en chunks, procesando cada mes de manera controlada y dividiendo archivos grandes en bloques de hasta 1 millón de filas para evitar errores de memoria o límites de Snowflake.
  ### Estrategia implementada

- **Ingesta mensual controlada:**  
  Cada archivo Parquet representa un mes de viajes para un servicio (`yellow` o `green`).  
  Antes de procesar un archivo se construye dinámicamente la URL y se descarga con `requests`.

- **Carga por chunks:**  
  Se divide en lotes de ~1M de filas.
  Cada chunk se exporta directamente a Snowflake con `write_pandas`, lo que permite manejar grandes volúmenes sin saturar memoria.

- **Columnas de control agregadas para trazabilidad:**
  - `INGESTED_AT_UTC`: marca de tiempo de ingesta.  
  - `CHUNK_ID`: indica el número de chunk dentro de ese mes.  
  - `SOURCE_YEAR` y `SOURCE_MONTH`: para auditoría y consultas históricas.  
  - `RUN_ID`: identificador único de ejecución para rastrear procesos.  

- **Registro de auditoría y control de idempotencia:**  
  - Cada mes procesado se registra en tablas de auditoría (`RAW.AUDIT_YELLOW` y `RAW.AUDIT_GREEN`) con el estado de la carga (`ok`, `fail`, `skip`).  
  - Antes de cargar un mes se consulta esta tabla: si ya existe con estado `ok`, el proceso lo **omite automáticamente** para evitar duplicados.  
  - Se definió una **PRIMARY KEY** sobre campos clave (`LPEP_PICKUP_DATETIME`, `LPEP_DROPOFF_DATETIME`, `PULOCATIONID`, `DOLOCATIONID`) para asegurar que no se inserten filas duplicadas si un proceso se vuelve a ejecutar.

 **Estadísticas finales:**
 En el esquema raw, donde se ingestaron los datos tal cual estaban en la página:
- Yellow Taxi: ~784.4M viajes
- Green Taxi: ~68M viajes

En el esquema analytics, donde se limpiaron los datos eliminando fechas incoherentes, outliers, e incoherencias:
- OBT_TRIPS: ~852.4M
- OBT_TRIPS_CLEAN: ~846.7M

---

## Configuración del entorno

### Requisitos previos
- Docker y Docker Compose instalados
- Cuenta Snowflake activa
- 8GB+ RAM recomendado

## Variables de ambiente

### Configuración `.env`

Copia `.env.example` a `.env` y configura tus credenciales:

```bash
# Snowflake Connection
SNOWFLAKE_ACCOUNT=tu_cuenta
SNOWFLAKE_USER=tu_usuario
SNOWFLAKE_PASSWORD=tu_contraseña
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_DATABASE=NYC_TAXI
SNOWFLAKE_ROLE=ACCOUNTADMIN

# Schemas
SNOWFLAKE_SCHEMA_RAW=RAW
SNOWFLAKE_SCHEMA_ANALYTICS=ANALYTICS

# Ingesta Parameters
START_YEAR=2015
END_YEAR=2025
SERVICES=yellow,green
BASE_URL=https://d37ci6vzurychx.cloudfront.net/trip-data
BATCH_SIZE=1000000

# Run Control
RUN_ID=auto  # auto-genera UUID, o especifica manualmente
```

### Descripción de variables

| Variable | Propósito | Ejemplo |
|----------|-----------|---------|
| `SNOWFLAKE_ACCOUNT` | Identificador de cuenta Snowflake | `GTYEDVG-GHFTHF` |
| `SNOWFLAKE_USER` | Usuario con permisos de escritura | `data_engineer` |
| `SNOWFLAKE_PASSWORD` | Contraseña del usuario | `***` |
| `SNOWFLAKE_WAREHOUSE` | Warehouse para ejecutar queries | `COMPUTE_WH` |
| `SNOWFLAKE_DATABASE` | Database destino | `NYC_TAXI` |
| `SNOWFLAKE_ROLE` | Rol con permisos suficientes | `ACCOUNTADMIN` |
| `SNOWFLAKE_SCHEMA_RAW` | Schema para datos crudos | `RAW` |
| `SNOWFLAKE_SCHEMA_ANALYTICS` | Schema para OBT | `ANALYTICS` |
| `START_YEAR` | Año inicial de carga | `2015` |
| `END_YEAR` | Año final de carga | `2025` |
| `SERVICES` | Servicios a procesar (separados por coma) | `yellow,green` |
| `BASE_URL` | URL base de archivos Parquet | `https://d37ci6vzurychx...` |
| `BATCH_SIZE` | Filas por batch en ingesta | `1000000` |
| `RUN_ID` | Identificador de ejecución | `auto` o UUID manual |

---

## Ejecución paso a paso

### 1. Levantar infraestructura

```bash
# Clonar repositorio
git clone <repo-url>
cd proyecto-03

# Configurar variables de ambiente
cp .env.example .env
nano .env  # Editar con tus credenciales

# Levantar Docker Compose
docker-compose up -d

# Verificar contenedores
docker-compose ps
```

**Servicios disponibles:**
- Jupyter Notebook: http://localhost:8888
- Spark UI: http://localhost:4040

### 2. Ejecutar notebooks en orden

#### Notebook 01: Ingesta RAW (~4-6 horas para 2015-2025)

```python
# En Jupyter: notebooks/01_ingesta_parquet_raw.ipynb
# Este notebook:
# - Descarga Parquet mes a mes desde NYC TLC
# - Carga en chunks de 1M filas
# - Crea tablas RAW.YELLOW_TAXIS y RAW.GREEN_TAXIS
# - Registra auditoría en RAW.AUDIT_YELLOW y RAW.AUDIT_GREEN
# - Implementa idempotencia (salta meses ya cargados)
```

**Output esperado:**
- `RAW.YELLOW_TAXIS`: 784.4M registros
- `RAW.GREEN_TAXIS`: ~68M registros
- Tablas de auditoría con estado por mes/año

#### Notebook 02: Enriquecimiento y Unificación ( ~1-2 horas)

```python
# notebooks/02_enriquecimiento_y_unificacion.ipynb
# Este notebook:
# - Carga catálogos (Taxi Zones, Payment Types, Rate Codes, Vendors)
# - Unifica Yellow + Green con UNION ALL
# - Hace JOINs con dimensiones
# - Crea RAW.UNIFIED_TRIPS (tabla intermedia enriquecida)
```

**Output esperado:**
- `RAW.UNIFIED_TRIPS`: ~852M registros con zonas y catálogos

#### Notebook 03: Construcción OBT (~30-40 min)

```python
# notebooks/03_construccion_obt.ipynb
# Este notebook:
# - Lee RAW.UNIFIED_TRIPS
# - Agrega columnas derivadas (trip_duration_min, avg_speed_mph, tip_pct)
# - Agrega columnas temporales (pickup_date, pickup_hour, day_of_week, etc.)
# - Crea ANALYTICS.OBT_TRIPS
# - Aplica PRIMARY KEY y técnica para idempotencia
```

**Output esperado:**
- `ANALYTICS.OBT_TRIPS`: ~852M registros con todas las métricas

#### Notebook 04: Validaciones y Exploración (~30-40 min)

```python
# notebooks/04_validaciones_y_exploracion.ipynb
# Este notebook:
# - Detecta anomalías (fechas fuera de rango, valores negativos)
# - Opcionalmente crea OBT_TRIPS_CLEAN
# - Genera reportes de calidad detallados
# - Valida nulos, rangos, coherencia
```

**Output esperado:**
- Reporte de calidad completo
- `ANALYTICS.OBT_TRIPS_CLEAN` (opcional): ~846M registros validados

#### Notebook 05: Análisis de Negocio (~20-30 min)

```python
# notebooks/05_data_analysis.ipynb
# Este notebook:
# - Responde 20 preguntas de negocio
# - Usa SQL optimizado en Snowflake
# - Genera DataFrames para cada pregunta
```

**Output esperado:**
- 20 DataFrames (df_q1 ... df_q20) con respuestas

---

## Diseño de esquemas

### Schema RAW

#### Tabla: `YELLOW_TAXIS`

| Columna | Tipo | Descripción |
|---------|------|-------------|
| `VENDORID` | NUMBER | ID del proveedor (1=CMT, 2=Curb, 6=Myle, 7=Helix) |
| `TPEP_PICKUP_DATETIME` | TIMESTAMP_NTZ | Fecha/hora de inicio del viaje |
| `TPEP_DROPOFF_DATETIME` | TIMESTAMP_NTZ | Fecha/hora de fin del viaje |
| `PASSENGER_COUNT` | NUMBER | Número de pasajeros |
| `TRIP_DISTANCE` | FLOAT | Distancia del viaje en millas |
| `RATECODEID` | NUMBER | Código de tarifa (1=Standard, 2=JFK, etc.) |
| `STORE_AND_FWD_FLAG` | VARCHAR(1) | Flag de almacenamiento (Y/N) |
| `PULOCATIONID` | NUMBER | ID de zona de pickup |
| `DOLOCATIONID` | NUMBER | ID de zona de dropoff |
| `PAYMENT_TYPE` | NUMBER | Tipo de pago (0-6) |
| `FARE_AMOUNT` | FLOAT | Tarifa base |
| `EXTRA` | FLOAT | Extras y recargos |
| `MTA_TAX` | FLOAT | Impuesto MTA |
| `TIP_AMOUNT` | FLOAT | Propina |
| `TOLLS_AMOUNT` | FLOAT | Peajes |
| `IMPROVEMENT_SURCHARGE` | FLOAT | Recargo de mejora |
| `TOTAL_AMOUNT` | FLOAT | Total del viaje |
| `CONGESTION_SURCHARGE` | FLOAT | Recargo por congestión |
| `AIRPORT_FEE` | FLOAT | Tarifa aeropuerto |
| `CBD_CONGESTION_FEE` | FLOAT | Tarifa congestión CBD |
| `RUN_ID` | STRING | UUID de la ejecución |
| `INGESTED_AT_UTC` | TIMESTAMP_NTZ | Timestamp de ingesta |
| `SOURCE_YEAR` | NUMBER | Año del dato fuente |
| `SOURCE_MONTH` | NUMBER | Mes del dato fuente |
| `CHUNK_ID` | VARCHAR(50) | Identificador de chunk (ej: "1/5") |

**PRIMARY KEY:** `(TPEP_PICKUP_DATETIME, TPEP_DROPOFF_DATETIME, PULOCATIONID, DOLOCATIONID)`

#### Tabla: `GREEN_TAXIS`

Similar a Yellow, con diferencias:
- `LPEP_PICKUP_DATETIME` y `LPEP_DROPOFF_DATETIME` (en vez de TPEP)
- `TRIP_TYPE` (1=Street-hail, 2=Dispatch)
- `EHAIL_FEE` (tarifa e-hail)

#### Tablas de Auditoría

```sql
CREATE TABLE RAW.AUDIT_YELLOW (
    SERVICE STRING,           -- 'yellow'
    YEAR NUMBER,
    MONTH NUMBER,
    STATUS STRING,            -- 'ok', 'fail', 'skip'
    ROW_COUNT NUMBER,
    ERROR_MESSAGE STRING,
    RUN_ID STRING,
    INGESTED_AT_UTC TIMESTAMP_NTZ
);
```

### Schema ANALYTICS

#### Tabla: `OBT_TRIPS` (One Big Table)

**Grano:** 1 fila = 1 viaje

**Columnas (47 totales):**

##### Dimensión Temporal (9 columnas)
- `PICKUP_DATETIME`, `DROPOFF_DATETIME`
- `PICKUP_DATE`, `PICKUP_HOUR`
- `DROPOFF_DATE`, `DROPOFF_HOUR`
- `DAY_OF_WEEK`, `MONTH`, `YEAR`

##### Dimensión Geográfica (8 columnas)
- `PU_LOCATION_ID`, `PU_ZONE`, `PU_BOROUGH`, `PU_SERVICE_ZONE`
- `DO_LOCATION_ID`, `DO_ZONE`, `DO_BOROUGH`, `DO_SERVICE_ZONE`

##### Dimensión de Servicio (9 columnas)
- `SERVICE_TYPE` (yellow/green)
- `VENDOR_ID`, `VENDOR_NAME`
- `RATE_CODE_ID`, `RATE_CODE_DESC`
- `PAYMENT_TYPE`, `PAYMENT_TYPE_DESC`
- `TRIP_TYPE`, `TRIP_TYPE_DESC`

##### Métricas de Viaje (3 columnas)
- `PASSENGER_COUNT`
- `TRIP_DISTANCE`
- `STORE_AND_FWD_FLAG`

##### Métricas Financieras (11 columnas)
- `FARE_AMOUNT`, `EXTRA`, `MTA_TAX`
- `TIP_AMOUNT`, `TOLLS_AMOUNT`
- `IMPROVEMENT_SURCHARGE`, `CONGESTION_SURCHARGE`
- `AIRPORT_FEE`, `CBD_CONGESTION_FEE`, `EHAIL_FEE`
- `TOTAL_AMOUNT`

##### Columnas Derivadas (3 columnas)
- `TRIP_DURATION_MIN` = `DATEDIFF(SECOND, PICKUP, DROPOFF) / 60`
- `AVG_SPEED_MPH` = `TRIP_DISTANCE / (DURATION / 60)`
- `TIP_PCT` = `(TIP_AMOUNT / FARE_AMOUNT) * 100`

##### Metadatos de Lineage (4 columnas)
- `RUN_ID`
- `INGESTED_AT_UTC`
- `SOURCE_YEAR`
- `SOURCE_MONTH`

**PRIMARY KEY:** `(PICKUP_DATETIME, DROPOFF_DATETIME, PU_LOCATION_ID, DO_LOCATION_ID, SERVICE_TYPE)`

**Supuestos y reglas de negocio:**

1. **Derivadas:**
   - `TRIP_DURATION_MIN`: NULL si fechas inválidas
   - `AVG_SPEED_MPH`: NULL si distancia=0 o duración=0
   - `TIP_PCT`: 0.0 si fare_amount=0 o tip_amount NULL

2. **Limpieza (en OBT_TRIPS_CLEAN):**
   - Fechas: 2015-2025 únicamente
   - Coherencia: pickup < dropoff
   - Duración: 0-1440 min (0-24 horas)
   - Distancia: 0-500 millas
   - Montos: ≥0 y <$10,000
   - Velocidad: 0-200 mph

3. **Idempotencia:**
   - Método de delete+insert
   - En carpeta de evidencias se puede encontrar más de esto

---

## Calidad y validación

### Validaciones implementadas (Notebook 04)

#### 1. Validación de Nulos
Columnas críticas verificadas:
- `PICKUP_DATETIME`, `DROPOFF_DATETIME`
- `PU_LOCATION_ID`, `DO_LOCATION_ID`
- `TRIP_DISTANCE`, `TOTAL_AMOUNT`
- `SERVICE_TYPE`

#### 2. Validación de Rangos
- **Fechas:** Solo 2015-2025
- **Duraciones:** 0-1440 minutos
- **Distancias:** 0-500 millas
- **Velocidades:** 0-200 mph
- **Montos:** ≥0 y <$10,000

#### 3. Validación de Coherencia
- Pickup < Dropoff (temporalmente)
- Passenger_count > 0
- Distancia=0 pero monto>0 (sospechoso)
- Propinas sin tarjeta (inusual)

#### 4. Análisis de Outliers
- Velocidades extremas (>100 mph): ~X registros
- Viajes ultra-largos (>100 mi): ~Y registros
- Tarifas extremas (>$500): ~Z registros

### Auditoría

**Dónde ver:**
- `RAW.AUDIT_YELLOW` y `RAW.AUDIT_GREEN`: Estado de carga por mes
- Notebook 04: Reporte completo de calidad
- Carpeta de evidencias

---

## 20 Preguntas de negocio (Notebook 05)

1. ✅ Top 10 zonas de pickup por volumen mensual
2. ✅ Top 10 zonas de dropoff por volumen mensual
3. ✅ Evolución mensual de total_amount y tip_pct por borough
4. ✅ Ticket promedio por service_type y mes
5. ✅ Viajes por hora del día y día de semana (picos)
6. ✅ P50/P90 de trip_duration_min por borough
7. ✅ avg_speed_mph por franja horaria (6-9, 17-20) y borough
8. ✅ Participación por payment_type_desc y relación con tip_pct
9. ✅ rate_code_desc con mayor trip_distance y total_amount
10. ✅ Mix yellow vs green por mes y borough
11. ✅ Top 20 flujos PU→DO por volumen y ticket promedio
12. ✅ Distribución de passenger_count y efecto en total_amount
13. ✅ Impacto de tolls_amount y congestion_surcharge por zona
14. ✅ Proporción viajes cortos vs largos por borough y estacionalidad
15. ✅ Diferencias por vendor en avg_speed_mph y trip_duration_min
16. ✅ Relación método de pago ↔ tip_amount por hora
17. ✅ Zonas con P99 duración/distancia fuera de rango (congestión)
18. ✅ Yield por milla (total_amount/trip_distance) por borough y hora
19. ✅ Cambios YoY en volumen y ticket promedio por service_type
20. ✅ Días con alta congestion_surcharge vs días normales

**Resultados guardados en:** `df_q1`, `df_q2`, ..., `df_q20` (DataFrames de pandas)

---

## Troubleshooting

### Errores comunes

#### 1. `ProgrammingError: Database 'RAW' does not exist`
**Causa:** Confusión entre database y schema  
**Solución:** Usar `DATABASE.SCHEMA.TABLE` en todas las queries
```python
# ❌ Incorrecto
cur.execute("SELECT * FROM RAW.TRIPS")

# ✅ Correcto
cur.execute(f"SELECT * FROM {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA_RAW}.TRIPS")
```

#### 2. `Primary key already exists`
**Causa:** Reejecutar notebook 03 sin DROP PRIMARY KEY  
**Solución:** El notebook ya maneja esto con try/except

#### 3. Ingesta muy lenta
**Causa:** Batch size muy grande o warehouse pequeño  
**Solución:**
- Reducir `BATCH_SIZE` en `.env` (probar 500,000)
- Usar warehouse más grande en Snowflake (`LARGE` o `X-LARGE`)

#### 4. Out of memory en Docker
**Causa:** Procesamiento de chunks muy grandes  
**Solución:**
```yaml
# En docker-compose.yml, aumentar memoria:
pyspark-notebook:
  deploy:
    resources:
      limits:
        memory: 8G
```

#### 5. Fechas anómalas en OBT
**Causa:** Datos fuente con fechas incorrectas  
**Solución:** Usar `OBT_TRIPS_CLEAN` (creado en notebook 04) que filtra anomalías

### Recomendaciones de performance

1. **Snowflake Warehouse:**
   - Ingesta RAW: `LARGE` o `X-LARGE`
   - Construcción OBT: `LARGE`
   - Análisis: `MEDIUM`

2. **Docker Resources:**
   - Mínimo: 4GB RAM, 2 CPU
   - Recomendado: 8GB RAM, 4 CPU

---

## Checklist de aceptación

- [x] Docker Compose levanta Spark y Jupyter Notebook
- [x] Todas las credenciales provienen de variables de ambiente (`.env`)
- [x] Cobertura 2015–2025 (Yellow/Green) cargada en raw con matriz y conteos por lote
- [x] `ANALYTICS.OBT_TRIPS` creada con columnas mínimas, derivadas y metadatos
- [x] Idempotencia verificada reingestando al menos un mes
- [x] Validaciones básicas documentadas (nulos, rangos, coherencia)
- [x] 20 preguntas respondidas (texto) usando la OBT
- [x] README claro: pasos, variables, esquema, decisiones, troubleshooting.
---
