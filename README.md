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

- **DAG sin archivo del día**: al disparar `medallion_pipeline` sin subir `transactions_<ds>.csv`, la tarea `bronze_clean` quedó en `up_for_retry` reintentando cada 30 minutos (hasta 48 veces) y bloqueando Silver/Gold, lo que demuestra que la estrategia de fechas faltantes funciona como se diseñó.
- **`dbt run` desde `/dbt`**: falla al intentar leer `transactions_20251201_clean.parquet` porque ese parquet aún no existía en `data/clean/`. Confirma que la configuración depende de `DS_NODASH` y de la salida de Bronze.  
- **`dbt test`**: mismo resultado; todos los tests quedaron en error por la misma causa (no encontrar el parquet del día). Es el comportamiento esperado hasta que Bronze genere la fuente correspondiente.
