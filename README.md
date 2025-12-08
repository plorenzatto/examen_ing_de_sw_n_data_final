# Medallion Architecture Demo (Airflow + dbt + DuckDB)

Este proyecto crea un pipeline de 3 pasos que replica la arquitectura medallion:

1. **Bronze**: Airflow lee un CSV crudo según la fecha de ejecución y aplica una limpieza básica con Pandas guardando un archivo parquet limpio.
2. **Silver**: Un `dbt run` carga el parquet en DuckDB y genera modelos intermedios.
3. **Gold**: `dbt test` valida la tabla final y escribe un archivo con el resultado de los data quality checks.

## Estructura

```
├── dags/
│   └── medallion_medallion_dag.py
├── data/
│   ├── raw/
│   │   └── transactions_20251205.csv
│   ├── clean/
│   └── quality/
├── dbt/
│   ├── dbt_project.yml
│   ├── models/
│   │   ├── staging/
│   │   └── marts/
│   └── tests/
├── include/
│   └── transformations.py
├── profiles/
│   └── profiles.yml
├── warehouse/
│   └── medallion.duckdb (se genera en tiempo de ejecución)
└── requirements.txt
```

## Requisitos

- Python 3.10+
- DuckDB CLI opcional para inspeccionar la base.

Instala dependencias:

```bash
python -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

## Configuración de variables de entorno

```bash
export AIRFLOW_HOME=$(pwd)/airflow_home
export DBT_PROFILES_DIR=$(pwd)/profiles
export DUCKDB_PATH=$(pwd)/warehouse/medallion.duckdb
export AIRFLOW__CORE__DAGS_FOLDER=$(pwd)/dags
export AIRFLOW__CORE__LOAD_EXAMPLES=False
```

## Inicializar Airflow

```bash
airflow standalone
```

En el output de `airflow standalone` buscar la contraseña para loguearse. Ej:
```
standalone | Airflow is ready
standalone | Login with username: admin  password: pPr9XXxFzgrgGd6U
```


## Ejecutar el DAG

1. Coloca/actualiza el archivo `data/raw/transactions_YYYYMMDD.csv`.


3. Desde la UI o CLI dispara el DAG usando la fecha deseada:

```bash
airflow dags trigger medallion_pipeline --run-id manual_$(date +%s)
```

El DAG ejecutará:

- `bronze_clean`: llama a `clean_daily_transactions` para crear `data/clean/transactions_<ds>_clean.parquet`.
- `silver_dbt_run`: ejecuta `dbt run` apuntando al proyecto `dbt/` y carga la data en DuckDB.
- `gold_dbt_tests`: corre `dbt test` y escribe `data/quality/dq_results_<ds>.json` con el status (`passed`/`failed`).

Si un test falla, el archivo igual se genera y el task termina en error para facilitar el monitoreo.

### Decisiones de diseño para manejo de insumos faltantes

Para cumplir con el requerimiento de que ningún día se procese si faltan archivos previos, el DAG define parámetros globales de reintentos y los reutiliza en cada tarea que depende de archivos físicos:

```python
default_args = {
    "owner": "airflow",
    "depends_on_past": True,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 48,  # intenta durante 24 horas
    "retry_delay": timedelta(minutes=30),
}
```

La tarea Bronze queda configurada así:

```python
bronze_clean = PythonOperator(
    task_id="bronze_clean",
    python_callable=clean_bronze_layer,
    op_kwargs={"execution_date": "{{ ds }}"},
    retries=48,
    retry_delay=timedelta(minutes=30),
)
```

**Comportamiento resultante**
- Si el archivo del día no existe, la task falla, reintenta cada 30 minutos y bloquea Silver/Gold hasta que llegue el insumo correcto.
- Cuando el archivo aparece, Bronze pasa a `success` automáticamente y el resto del pipeline continúa.
- Se evita procesar días futuros o inventar datos, cumpliendo con la consigna de reintentar hasta contar con la data real.

## Ejecutar dbt manualmente

```bash
cd dbt
dbt run
DBT_PROFILES_DIR=../profiles dbt test
```

Asegúrate de exportar `CLEAN_DIR`, `DS_NODASH` y `DUCKDB_PATH` si necesitas sobreescribir valores por defecto:

```bash
export CLEAN_DIR=$(pwd)/../data/clean
export DS_NODASH=20251205
export DUCKDB_PATH=$(pwd)/../warehouse/medallion.duckdb
```

## Observabilidad de Data Quality

Cada corrida crea `data/quality/dq_results_<ds>.json` similar a:

```json
{
  "ds_nodash": "20251205",
  "status": "passed",
  "stdout": "...",
  "stderr": ""
}
```

Ese archivo puede ser ingerido por otras herramientas para auditoría o alertas.


## Verificación de resultados por capa

### Bronze
1. Revisa que exista el parquet más reciente:
    ```bash
    $ find data/clean/ | grep transactions_*
    data/clean/transactions_20251201_clean.parquet
    ```
2. Inspecciona las primeras filas para confirmar la limpieza aplicada:
    ```bash
    duckdb -c "
      SELECT *
      FROM read_parquet('data/clean/transactions_20251201_clean.parquet')
      LIMIT 5;
    "
    ```

### Silver
1. Abre el warehouse y lista las tablas creadas por dbt:
    ```bash
    duckdb warehouse/medallion.duckdb -c ".tables"
    ```
2. Ejecuta consultas puntuales para validar cálculos intermedios:
    ```bash
    duckdb warehouse/medallion.duckdb -c "
      SELECT *
      FROM fct_customer_transactions
      LIMIT 10;
    "
    ```

### Gold
1. Revisa que exista el parquet más reciente:
    ```bash
    $ find data/quality/*.json
    data/quality/dq_results_20251201.json
    ```

2. Confirma la generación del archivo de data quality:
    ```bash
    cat data/quality/dq_results_20251201.json | jq
    ```

3. En caso de fallos, inspecciona `stderr` dentro del mismo JSON o revisa los logs del task en la UI/CLI de Airflow para identificar la prueba que reportó error.


## Formato y linting

Usa las herramientas incluidas en `requirements.txt` para mantener un estilo consistente y detectar problemas antes de ejecutar el DAG.

### Black (formateo)

Aplica Black sobre los módulos de Python del proyecto. Añade rutas extra si incorporas nuevos paquetes.

```bash
black dags include
```

### isort (orden de imports)

Ordena automáticamente los imports para evitar diffs innecesarios y mantener un estilo coherente.

```bash
isort dags include
```

### Pylint (estático)

Ejecuta Pylint sobre las mismas carpetas para detectar errores comunes y mejorar la calidad del código.

```bash
pylint dags/*.py include/*.py
```

Para ejecutar ambos comandos de una vez puedes usar:

```bash
isort dags include && black dags include && pylint dags/*.py include/*.py
```

## TODOs
Necesarios para completar el workflow:
- [ ] Implementar tareas de Airflow.
- [ ] Implementar modelos de dbt según cada archivo schema.yml.
- [ ] Implementar pruebas de dbt para asegurar que las tablas gold estén correctas.
- [ ] Documentar mejoras posibles para el proceso considerado aspectos de escalabilidad y modelado de datos.
Nice to hace:
- [ ] Manejar el caso que no haya archivos para el dia indicado.

## Entorno local (setup)

Para correr este proyecto en local:

1. Activar el entorno virtual utilizado en la materia:

   ```bash
   source ~/venv/bin/activate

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

Resultado final
* La capa Bronze genera correctamente transactions_<ds>_clean.parquet.
* Los modelos dbt Silver y Gold funcionan OK.
* dbt run crea los modelos sin errores.
* dbt test pasa 16 tests exitosamente.
* Los resultados se validaron manualmente en DuckDB.
