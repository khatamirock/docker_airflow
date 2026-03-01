import json
import os
import logging
import pendulum
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

# --- CONFIGURATION ---
JSON_FILE_PATH = '/data/prize.json'
TABLE_NAME = 'nobel_prizes_v4'
POSTGRES_CONN_ID = 'my_postgres_conn'

# ── Column rename map: JSON field → DB column name ──────────────────────────
# Any field in this map gets renamed before comparing against the DB schema.
# Add future renames here and nothing else needs to change.
COLUMN_MAPPING = {
    'id': 'laureate_id',
    'overallMotivation': 'overall_motivation',
}

# ── Base columns (always present in the table) ───────────────────────────────
BASE_COLUMNS = [
    'year', 'category', 'overall_motivation',
    'laureate_id', 'firstname', 'surname', 'motivation', 'share'
]

# Primary key columns (must not appear in the ON CONFLICT DO UPDATE clause)
PK_COLUMNS = {'year', 'category', 'laureate_id'}


# ─────────────────────────────────────────────
# TASK 1: Create Base Table
# ─────────────────────────────────────────────
def create_table_task():
    """
    Creates (or recreates) the base table with the known fixed columns.
    Extra/dynamic columns will be added later by detect_and_evolve_schema.
    """
    logging.info(f"Dropping and recreating base table {TABLE_NAME}...")
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    sql = f"""
        DROP TABLE IF EXISTS {TABLE_NAME};
        CREATE TABLE {TABLE_NAME} (
            year                INT,
            category            VARCHAR(100),
            overall_motivation  TEXT,
            laureate_id         INT,
            firstname           VARCHAR(255),
            surname             VARCHAR(255),
            motivation          TEXT,
            share               INT,
            PRIMARY KEY (year, category, laureate_id)
        );
    """
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            conn.commit()
    logging.info(f"Base table {TABLE_NAME} created successfully.")


# ─────────────────────────────────────────────
# TASK 2: Extract JSON Columns → XCom
# ─────────────────────────────────────────────
def extract_and_push_columns(**context):
    """
    Loads the JSON, flattens it with pd.json_normalize, and pushes the
    list of raw column names to XCom for the schema-evolution task to consume.
    """
    logging.info("Loading JSON and extracting column names...")

    if not os.path.exists(JSON_FILE_PATH):
        raise FileNotFoundError(f"JSON file not found at {JSON_FILE_PATH}")

    with open(JSON_FILE_PATH, 'r', encoding='utf-8') as f:
        data = json.load(f)

    prizes_data = [p for p in data.get('prizes', []) if 'laureates' in p]

    df = pd.json_normalize(
        prizes_data,
        record_path=['laureates'],
        meta=['year', 'category', 'overallMotivation'],
        errors='ignore'
    )

    raw_columns = list(df.columns)
    logging.info(f"Flattened {len(df)} rows. Raw columns from JSON: {raw_columns}")

    # Push raw column names so next task can apply rename mapping and compare
    context['ti'].xcom_push(key='raw_columns', value=raw_columns)
    logging.info("Raw column list pushed to XCom under key='raw_columns'.")


# ─────────────────────────────────────────────
# TASK 3: Detect Schema Drift & Evolve DB Table
#
# KEY DIFFERENCE FROM V3:
#   v3 compared JSON columns against a hardcoded EXPECTED_COLUMNS set
#   and only LOGGED the drift — it did nothing about it.
#
#   v4 compares against the ACTUAL DB TABLE COLUMNS (queried via
#   information_schema), then ALTERS the table to add any missing
#   columns before the ETL runs. No data is lost.
# ─────────────────────────────────────────────
def detect_and_evolve_schema(**context):
    """
    1. Pull raw JSON columns from XCom.
    2. Apply COLUMN_MAPPING renames to get DB-friendly names.
    3. Query actual DB columns from information_schema.
    4. Compute extra columns = renamed JSON cols - DB cols.
    5. ALTER TABLE to add each extra column (as TEXT — safe default).
    6. Push the full ordered column list for the ETL task.
    """
    ti = context['ti']

    # ── Step 1: Pull raw JSON columns from XCom ──────────────────────────────
    raw_columns = ti.xcom_pull(task_ids='extract_columns', key='raw_columns')
    if raw_columns is None:
        raise ValueError("No column list found in XCom! Did 'extract_columns' run?")

    # ── Step 2: Apply rename mapping ─────────────────────────────────────────
    renamed_columns = [COLUMN_MAPPING.get(c, c) for c in raw_columns]
    logging.info(f"Renamed JSON columns (DB-side names): {renamed_columns}")

    # ── Step 3: Query actual DB columns ──────────────────────────────────────
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    rows = hook.get_records(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_name = %s
        ORDER BY ordinal_position;
        """,
        parameters=(TABLE_NAME,)
    )
    db_columns = {row[0] for row in rows}
    logging.info(f"Current DB columns for {TABLE_NAME}: {sorted(db_columns)}")

    # ── Step 4: Find extra columns (in JSON but not in DB) ───────────────────
    extra_cols = [c for c in renamed_columns if c not in db_columns]

    if extra_cols:
        logging.warning("!!!" + "=" * 50 + "!!!")
        logging.warning(f"SCHEMA DRIFT DETECTED! Extra columns in JSON not in DB: {extra_cols}")
        logging.warning("Evolving DB schema automatically — adding these columns...")
        logging.warning("!!!" + "=" * 50 + "!!!")

        # ── Step 5: ALTER TABLE to add each extra column ─────────────────────
        with hook.get_conn() as conn:
            with conn.cursor() as cur:
                for col in extra_cols:
                    alter_sql = f'ALTER TABLE {TABLE_NAME} ADD COLUMN IF NOT EXISTS "{col}" TEXT;'
                    logging.info(f"Executing: {alter_sql}")
                    cur.execute(alter_sql)
            conn.commit()

        logging.info(f"Table evolved. Added columns: {extra_cols}")
    else:
        logging.info("No schema drift. DB is already in sync with JSON.")

    # ── Step 6: Push full column list for ETL ────────────────────────────────
    # renamed_columns already contains everything (base + extras), in JSON order
    ti.xcom_push(key='extra_cols', value=extra_cols)
    ti.xcom_push(key='all_insert_cols', value=renamed_columns)
    logging.info(f"Full column list for ETL pushed to XCom: {renamed_columns}")


# ─────────────────────────────────────────────
# HELPER: Build dynamic UPSERT SQL
# ─────────────────────────────────────────────
def build_upsert_sql(table: str, columns: list, pk_columns: set) -> str:
    """
    Builds an INSERT ... ON CONFLICT ... DO UPDATE SET ... SQL string.

    - columns    : all columns to insert (in order)
    - pk_columns : columns that form the primary key (skipped in UPDATE SET)

    Example output:
        INSERT INTO t ("year", "firstname")
        VALUES (%s, %s)
        ON CONFLICT (year, category, laureate_id)
        DO UPDATE SET "firstname" = EXCLUDED."firstname";
    """
    col_list   = ', '.join(f'"{c}"' for c in columns)
    values     = ', '.join(['%s'] * len(columns))
    update_set = ', '.join(
        f'"{c}" = EXCLUDED."{c}"'
        for c in columns if c not in pk_columns
    )
    pk_list    = ', '.join(pk_columns)
    return f"""
        INSERT INTO {table} ({col_list})
        VALUES ({values})
        ON CONFLICT ({pk_list})
        DO UPDATE SET {update_set};
    """


# ─────────────────────────────────────────────
# TASK 4: ETL — Transform & Dynamic UPSERT
# ─────────────────────────────────────────────
def etl_json_to_postgres(**kwargs):
    """
    Loads the JSON, normalizes it, renames columns, then performs a fully
    dynamic UPSERT that includes any extra columns added by schema evolution.
    """
    logging.info(f"Starting v4 Pandas ETL for table {TABLE_NAME}...")

    if not os.path.exists(JSON_FILE_PATH):
        raise FileNotFoundError(f"JSON file not found at {JSON_FILE_PATH}")

    with open(JSON_FILE_PATH, 'r', encoding='utf-8') as f:
        data = json.load(f)

    prizes_data = [p for p in data.get('prizes', []) if 'laureates' in p]

    df = pd.json_normalize(
        prizes_data,
        record_path=['laureates'],
        meta=['year', 'category', 'overallMotivation'],
        errors='ignore'
    )
    logging.info(f"Flattened {len(df)} rows using Pandas.")

    # ── Pull the column list decided by schema evolution task ─────────────────
    ti = kwargs['ti']
    all_insert_cols = ti.xcom_pull(task_ids='detect_drift', key='all_insert_cols')
    extra_cols = ti.xcom_pull(task_ids='detect_drift', key='extra_cols')

    if extra_cols:
        logging.info(f"ETL will also insert extra (evolved) columns: {extra_cols}")

    # ── Rename columns to DB-friendly names ───────────────────────────────────
    df = df.rename(columns=COLUMN_MAPPING)

    # ── Type coercions ────────────────────────────────────────────────────────
    df['year'] = pd.to_numeric(df['year'], errors='coerce').fillna(0).astype(int)
    df['laureate_id'] = pd.to_numeric(df['laureate_id'], errors='coerce')
    df['share'] = pd.to_numeric(df['share'], errors='coerce')

    # ── Ensure all target columns exist (fill missing with None/NULL) ─────────
    for col in all_insert_cols:
        if col not in df.columns:
            df[col] = None

    df_final = df[all_insert_cols]

    # ── Build DYNAMIC UPSERT SQL ──────────────────────────────────────────────
    upsert_sql = build_upsert_sql(TABLE_NAME, all_insert_cols, PK_COLUMNS)
    logging.info(f"Dynamic UPSERT SQL:\n{upsert_sql}")

    records = df_final.where(pd.notnull(df_final), None).to_records(index=False).tolist()
    logging.info(f"Upserting {len(records)} records...")

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.executemany(upsert_sql, records)
            conn.commit()

    logging.info(f"v4 ETL complete. {len(records)} records upserted into {TABLE_NAME}.")


# ─────────────────────────────────────────────
# TASK 5: Show Data
# ─────────────────────────────────────────────
def show_data_task(**kwargs):
    """
    Logs total row count and the first 20 rows of the table.
    Dynamically fetches all columns so any schema-evolved columns are shown too.
    """
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

    count = hook.get_first(f"SELECT COUNT(*) FROM {TABLE_NAME}")[0]
    logging.info(f"Total records in {TABLE_NAME}: {count}")

    # Fetch actual columns so evolved columns are included in the display
    col_rows = hook.get_records(
        """
        SELECT column_name FROM information_schema.columns
        WHERE table_name = %s ORDER BY ordinal_position;
        """,
        parameters=(TABLE_NAME,)
    )
    columns = [r[0] for r in col_rows]
    col_select = ', '.join(f'"{c}"' for c in columns)

    sql = f"""
        SELECT {col_select}
        FROM {TABLE_NAME}
        ORDER BY year DESC LIMIT 20;
    """
    rows = hook.get_records(sql)

    if not rows:
        logging.warning(f"!!! No data found in table {TABLE_NAME} !!!")
        return

    header_line = " | ".join(f"{h:<14}" for h in columns)
    separator = "-" * len(header_line)

    print("\n" + separator)
    print(header_line)
    print(separator)
    for row in rows:
        formatted = [
            str(item)[:11] + ".." if isinstance(item, str) and len(str(item)) > 11
            else str(item)
            for item in row
        ]
        print(" | ".join(f"{str(v):<14}" for v in formatted))
    print(separator + "\n")


# ─────────────────────────────────────────────
# DAG DEFINITION
# ─────────────────────────────────────────────
with DAG(
    dag_id='anobel_prize_migration4',
    start_date=pendulum.datetime(2026, 1, 1, tz='Asia/Dhaka'),
    schedule_interval=None,
    catchup=False,
    tags=['pandas', 'xcom', 'schema_evolution', 'nobel', 'migration_v4']
) as dag:

    # Task 1: Drop & recreate base table
    t1 = PythonOperator(
        task_id='create_table',
        python_callable=create_table_task
    )

    # Task 2: Load JSON → push raw column list via XCom
    t2 = PythonOperator(
        task_id='extract_columns',
        python_callable=extract_and_push_columns,
        provide_context=True
    )

    # Task 3: Compare JSON cols vs ACTUAL DB cols → ALTER TABLE for extras
    t3 = PythonOperator(
        task_id='detect_drift',
        python_callable=detect_and_evolve_schema,
        provide_context=True
    )

    # Task 4: Full ETL + dynamic UPSERT (all columns incl. evolved ones)
    t4 = PythonOperator(
        task_id='run_etl',
        python_callable=etl_json_to_postgres,
        provide_context=True
    )

    # Task 5: Show results (dynamically fetches column names)
    t5 = PythonOperator(
        task_id='show_data',
        python_callable=show_data_task,
        provide_context=True
    )

    t1 >> t2 >> t3 >> t4 >> t5
