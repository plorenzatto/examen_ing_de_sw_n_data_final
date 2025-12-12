# Medallion Architecture Demo (Airflow + dbt + DuckDB)

Pipeline educativo que implementa la arquitectura medallion:

1. **Bronze**: Airflow limpia el CSV diario y escribe `transactions_<ds>_clean.parquet`.
2. **Silver**: `dbt run` carga el parquet en DuckDB y expone `stg_transactions`.
3. **Gold**: `dbt test` valida `fct_customer_transactions` y publica los resultados en JSON.

---

## 1. Estructura del repositorio

```
├── dags/                    # DAG de Airflow
├── data/
│   ├── raw/                 # CSV crudos (input del día)
│   ├── clean/               # Parquets generados por Bronze
│   └── quality/             # Resultados de data quality
├── dbt/                     # Proyecto dbt (modelos, tests)
├── include/                 # Utilidades Python (limpieza)
├── profiles/                # profiles.yml usado por dbt
├── warehouse/               # DuckDB utilizado como warehouse
└── requirements.txt
```

---

## 2. Requisitos y setup rápido

- Python 3.10+
- DuckDB CLI para depurar

```bash
python -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

Variables necesarias antes de ejecutar Airflow/dbt:

```bash
export AIRFLOW_HOME=$(pwd)/airflow_home
export AIRFLOW__CORE__DAGS_FOLDER=$(pwd)/dags
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export DBT_PROFILES_DIR=$(pwd)/profiles
export DUCKDB_PATH=$(pwd)/warehouse/medallion.duckdb
export CLEAN_DIR=$(pwd)/data/clean
export DS_NODASH=20251201        # ajustar según el día a procesar
```

---

## 3. Orquestación con Airflow

1. Coloca el CSV del día en `data/raw/transactions_<ds>.csv`.
2. Inicia Airflow (`airflow standalone`) y toma las credenciales impresas por consola.
3. Desde la UI o CLI dispara el DAG para la fecha deseada:

```bash
airflow dags trigger medallion_pipeline --run-id manual_$(date +%s)
```

### 3.1 Estrategia ante fechas sin archivo

El DAG incorpora los siguientes mecanismos para cumplir con la política de “no procesar hasta recibir el archivo”:

- `depends_on_past=True` y `catchup=True`: bloquean cada corrida hasta que la fecha anterior termine en `success`.
- `bronze_clean` incluye `retries=48` y `retry_delay=timedelta(minutes=30)`: si falta `transactions_<ds>.csv`, la tarea falla y se reintenta automáticamente durante 24 h.
- Mientras Bronze siga reintentando, Silver/Gold no corren ni avanzan días futuros.
- Al subir el archivo correcto, Bronze detecta la presencia en el siguiente retry y el pipeline continúa sin intervención manual.

Resultado: nunca se generan datos ficticios y todos los insumos se procesan en orden cronológico.

---

## 4. Ejecutar dbt manualmente

```bash
cd dbt
dbt run
DBT_PROFILES_DIR=../profiles dbt test
```

Variables clave si corrés desde fuera del DAG:

```bash
export CLEAN_DIR=$(pwd)/../data/clean
export DS_NODASH=20251201
export DUCKDB_PATH=$(pwd)/../warehouse/medallion.duckdb
```

> ℹ️ Recordatorio: dbt debe ejecutarse desde la carpeta `dbt/` (o pasando `--project-dir dbt`).  
> Si se corre desde la raíz, dbt no encuentra `dbt_project.yml` y cancela la ejecución.

---

## 5. Observabilidad y verificación

- Gold persiste `data/quality/dq_results_<ds>.json` con `stdout`/`stderr` de `dbt test`.
- Validación rápida por capa:
  - Bronze: `find data/clean/ -name 'transactions_*'` + `duckdb -c "SELECT * FROM read_parquet(...)"`.
  - Silver: `duckdb warehouse/medallion.duckdb -c ".tables"` y `SELECT * FROM stg_transactions LIMIT 5`.
  - Gold: `duckdb warehouse/medallion.duckdb -c "SELECT * FROM fct_customer_transactions LIMIT 10"`.

---

## 6. Formato y linting

```bash
isort dags include
black dags include
pylint dags/*.py include/*.py
```

---

## 7. Convenciones en modelos dbt

Se utilizan nombres de CTE descriptivos (`source`, `tx`, `cust`, etc.) para mantener legibilidad.  
Ejemplos:
- `stg_transactions`: CTE `source` para el parquet de Bronze.
- `fct_customer_transactions`: CTE `base`/`aggregated` según la capa.

---

## 8. Trazabilidad de implementación

### 8.1 Modelos dbt
- **Silver (`stg_transactions`)**: lee el parquet limpio, castea tipos, normaliza `status` y descarta filas inválidas para satisfacer el `schema.yml`.
- **Gold (`fct_customer_transactions`)**: agrega métricas por `customer_id` (`transaction_count`, `total_amount_completed`, `total_amount_all`) usando `coalesce` para eliminar nulos.

### 8.2 Problemas resueltos
1. **Parquet no encontrado** → exportar `CLEAN_DIR`, `DS_NODASH`, `DUCKDB_PATH`, `DBT_PROFILES_DIR` coherentes con el archivo generado.
2. **Entorno Python inconsistente** → ejecutar con el binario correcto del venv (`~/venv/bin/python3.12`).
3. **Uso de `Path` en `clean_daily_transactions`** → invocar pasando `Path('data/raw')`/`Path('data/clean')`.
4. **Tests fallando por tipos** → completar el modelo Silver con casteos y normalización.

---

## 9. TODOs y estado

- [x] Implementar tareas de Airflow  
  - `medallion_medallion_dag.py` crea Bronze/Silver/Gold con reintentos y escritura de resultados.
- [x] Implementar modelos dbt según schema.yml  
  - `stg_transactions.sql` y `fct_customer_transactions.sql` reflejan los requisitos de cada `schema.yml`.
- [x] Implementar pruebas de dbt para la capa Gold  
  - Tests nativos + genérico `non_negative` en `dbt/tests/generic/non_negative.sql`.
- [x] Documentar decisiones de diseño y mejoras  
  - Secciones 3 (estrategia de fechas), 7 (convenciones) y 8 (trazabilidad) cubren la documentación.
- [x] Manejar el caso en que no haya archivos para el día indicado  
  - Retries configurados en Bronze y dependencia entre corridas impiden avanzar sin insumo.

---

## 10. Entorno local

Recomendado seguir el setup del laboratorio de la materia:

```bash
source ~/venv/bin/activate
```

---

## 11. Resultado actual

- Bronze genera `transactions_<ds>_clean.parquet`.
- `dbt run` crea `stg_transactions` + `fct_customer_transactions`.
- `dbt test` pasa los 16 checks definidos.
- Los resultados se validaron manualmente usando DuckDB CLI.

---

## 12. Registro de testeos 

## Convenciones de nombrado en modelos dbt (utilizadas en este proyecto)

Para mantener consistencia y claridad en los modelos dbt, seguimos convenciones de la industria para nombrar los CTEs (Common Table Expressions) dentro de los modelos SQL. Estas convenciones no son obligatorias, pero mejoran la lectura y el mantenimiento del código, especialmente en proyectos de arquitectura Medallion.

**Convenciones utilizadas:**

- `tx` → tablas o CTEs relacionados con *transactions*
- `cust` → tablas o CTEs relacionados con *customers*
- `orders` → tablas o CTEs relacionados con *orders*
- `payments` → tablas o CTEs relacionados con *payments*

En este proyecto, por ejemplo:

- En el modelo **`stg_transactions`** se utiliza `source` como CTE inicial porque representa los datos leídos directamente desde la capa *Bronze* (parquet limpio generado por Airflow).
- En el modelo **`fct_customer_transactions`**, el CTE se llama `tx` porque contiene datos específicos de transacciones ya normalizadas desde la capa *Silver*.

Esta nomenclatura ayuda a:
- identificar rápidamente qué representa cada CTE,
- mantener orden en modelos que tienen múltiples transformaciones,
- facilitar la revisión de código en equipo.

### Notas de implementación y resolución de problemas

Esta sección documenta las implementaciones realizadas en los modelos de dbt y los problemas enfrentados durante el desarrollo, junto con su solución. El objetivo es garantizar la trazabilidad técnica del proyecto.

## Implementación de modelos dbt

1. Silver: stg_transactions

Se completó el modelo para:

* Leer el archivo parquet limpio generado en la capa Bronze.
* Castear los tipos según schema.yml.
* Normalizar la columna status.
* Garantizar compatibilidad con todos los tests.

2. Gold: fct_customer_transactions

Se implementó el modelo de agregaciones:
* Conteo de transacciones por cliente.
* Total de montos para transacciones con status = 'completed'.
* Total de montos considerando todas las transacciones.

## Problemas encontrados y cómo se resolvieron
1. dbt no encontraba el parquet. El error era el siguiente:
IO Error: No files found that match the pattern ".../transactions_<ds>_clean.parquet"

Causa:
Las variables de entorno no coincidían con la fecha del archivo generado.

Solución:

export CLEAN_DIR=$(pwd)/data/clean
export DS_NODASH=20251201
export DUCKDB_PATH=$(pwd)/warehouse/medallion.duckdb
export DBT_PROFILES_DIR=$(pwd)/profiles

2. El Python de venv no era el mismo que ejecutaba las librerías

El comando python usaba Python 3.10, mientras que pip instalaba todo en Python 3.12, generando: ModuleNotFoundError: No module named 'pandas'

Solución:
Usar explícitamente el Python correcto: /Users/clarakearney/venv/bin/python3.12 y verificar rutas

3. La función clean_daily_transactions esperaba rutas tipo Path
Error inicial: TypeError: unsupported operand type(s) for /: 'str' and 'str'

Causa:
La función usa raw_dir / archivo y eso solo funciona si raw_dir es Path. La solución:
/Users/clarakearney/venv/bin/python3.12 -c "
from include.transformations import clean_daily_transactions;
from datetime import datetime;
from pathlib import Path;
clean_daily_transactions(datetime(2025, 12, 1), Path('data/raw'), Path('data/clean'))
"

4. Tests fallaban por tipos incorrectos en Silver

Causas:
* amount como string
* status sin normalizar
* Tipos incorrectos al leer el parquet

Solución: Completar el modelo Silver con casteos y normalización (ver sección Silver).

5. Airflow no podía escribir parquet en Bronze

Causa:
Faltaba engine parquet en el entorno (pyarrow/fastparquet).

Solución:
Instalar `pyarrow` en el venv (`pip install pyarrow`).

6. Airflow fallaba al pushear XCom en Bronze

Causa:
Se retornaba `Path` y XCom no serializa ese tipo.

Solución:
Bronze retorna la ruta como `str` (`as_posix()`).

7. Segfaults (SIGSEGV) al correr dbt/duckdb en macOS

Causa:
Fork/Arrow/DuckDB en macOS puede fallar con múltiples threads y sin flags de seguridad.

Solución:
- Forzar `PYTHONFAULTHANDLER=1`, `no_proxy=*`, `OBJC_DISABLE_INITIALIZE_FORK_SAFETY=YES`.
- Correr dbt con `--threads 1` e invocarlo como `python -m dbt.cli.main`.

8. dbt no encontrado desde Airflow

Causa:
En dbt 1.10 el entrypoint es `dbt.cli.main`, no `dbt.main`.

Solución:
Invocar con `python -m dbt.cli.main`.

9. Runs falladas por falta de CSV diario

Causa:
Archivo `data/raw/transactions_YYYYMMDD.csv` inexistente para algunas fechas.

Solución:
Duplicar un CSV existente con el nombre de la fecha faltante (ej. 20251208) antes de reintentar el run.

Resultado final
* La capa Bronze genera correctamente transactions_<ds>_clean.parquet.
* Los modelos dbt Silver y Gold funcionan OK.
* dbt run crea los modelos sin errores.
* dbt test pasa 16 tests exitosamente.
* Los resultados se validaron manualmente en DuckDB.

## Notas operativas recientes (diciembre 2025)
- Airflow: el task Bronze ahora devuelve la ruta como string (no `Path`) para evitar errores de serialización en XCom.
- Airflow (macOS): se fuerza `PYTHONFAULTHANDLER=1`, `no_proxy=*` y `OBJC_DISABLE_INITIALIZE_FORK_SAFETY=YES` en el proceso del DAG para reducir segfaults por fork. dbt se ejecuta con las mismas vars y `--threads 1`, invocado via `python -m dbt.cli.main` (dbt 1.10).
- CLI dbt: se instaló `dbt-duckdb` en `~/.venv`. Ejemplo manual:
  ```
  DBT_PROFILES_DIR=profiles \
  CLEAN_DIR=data/clean \
  DUCKDB_PATH=warehouse/medallion.duckdb \
  DS_NODASH=20251201 \
  ~/.venv/bin/dbt run --project-dir dbt
  ```
- Backfill: se duplicaron CSVs en `data/raw/transactions_2025120{1..7}.csv` para que el DAG encuentre datos en el rango 01–07 de diciembre. Ajustar si se agregan más días.
- Calidad de montos: el test genérico `non_negative` (dbt/tests/generic/non_negative.sql) se aplica en los schema.yml sobre columnas numéricas; falla si hay valores negativos o nulos. Últimos `dbt test` pasaron OK en 01–08 dic.

---

## 13. Mejoras propuestas (escalabilidad y modelado de datos)

### Escalabilidad del proceso
- **Orquestación multi-run**: habilitar particionamiento por `customer_id` o por rango horario para correr múltiples tareas Bronze/Silver en paralelo dentro del DAG. Esto permite absorber mayor volumen de archivos diarios o ventanas intradía sin bloquear al resto de clientes.
- **Almacenamiento desacoplado**: mover los outputs de Bronze/Silver a un data lake en S3/GCS/Azure Blob utilizando formatos columnar (Parquet/Iceberg). Con esto se habilitan readers concurrentes, versionado y catálogos externos, reduciendo la presión sobre el disco local de DuckDB.
- **Materializaciones incrementales en dbt**: hoy los modelos son `table` y reescriben todo. Configurar `incremental` + `unique_key=transaction_id` y macros de `is_incremental()` evitaría releer todos los días previos, mejorando tiempos de backfill y costos.
- **Autoescalado de workers**: si Airflow se despliega en Kubernetes/Celery, se puede escalar el número de workers en función de la cola de tareas y del tamaño estimado de cada archivo, manteniendo SLAs cuando aumente la frecuencia de ingesta.

### Modelado de datos
- **Dimensiones conformadas**: definir modelos `dim_customer`, `dim_status` o `dim_payment_method` que centralicen atributos estáticos y metadata. Esto simplifica los joins en Gold y habilita métricas coherentes entre futuros data marts.
- **Capa semántica adicional**: crear marts específicos (por ejemplo, `mrt_revenue_daily`, `mrt_customer_retention`) sobre `fct_customer_transactions` para exponer métricas listas para BI sin recalcular agregaciones.
- **Historización/SCD**: si los atributos de clientes cambian con el tiempo, incorporar Slowly Changing Dimensions (SCD tipo 2) permite analizar métricas con la versión correcta del cliente.
- **Data quality avanzado**: extender los tests de dbt con checks de `accepted_values` para `status`, `relationships` entre transacciones y clientes externos, y pruebas de distribución (por ejemplo, detectar outliers en `amount`). Complementar con alertas automáticas en `data/quality`.
- **Catálogo y linaje**: integrar herramientas como dbt docs + OpenMetadata para documentar columnas, owners y dependencias. Esto hace que las mejoras de modelado sean rastreables y auditables.
