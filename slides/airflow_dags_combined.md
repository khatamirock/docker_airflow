---
marp: true
theme: default
class: invert
paginate: true
style: |
  :root {
    --color-bg: #0d1117;
    --color-fg: #e6edf3;
    --color-blue: #58a6ff;
    --color-green: #3fb950;
    --color-muted: #8b949e;
    --color-border: #30363d;
    --color-surface: #161b22;
  }

  section {
    background-color: #0d1117;
    color: #e6edf3;
    font-family: 'Segoe UI', system-ui, sans-serif;
    padding: 36px 48px;
    font-size: 15px;
  }

  h1 {
    color: #58a6ff;
    font-size: 1.7em;
    border-bottom: 2px solid #30363d;
    padding-bottom: 0.15em;
    margin: 0 0 0.4em 0;
  }

  h2 {
    color: #79c0ff;
    font-size: 1.15em;
    margin: 0.6em 0 0.2em 0;
  }

  h3 {
    color: #3fb950;
    font-size: 0.95em;
    margin: 0.5em 0 0.15em 0;
  }

  p, li {
    color: #c9d1d9;
    font-size: 0.82em;
    line-height: 1.55;
    margin: 0.2em 0;
  }

  ul { margin: 0.2em 0 0.2em 1.2em; padding: 0; }

  code {
    background: #161b22;
    color: #ff7b72;
    padding: 1px 5px;
    border-radius: 4px;
    font-size: 0.82em;
    font-family: 'Cascadia Code', 'Consolas', monospace;
  }

  pre {
    background: #161b22;
    border: 1px solid #30363d;
    border-radius: 6px;
    padding: 10px 14px;
    font-size: 0.68em;
    line-height: 1.5;
    margin: 0.4em 0;
    overflow: hidden;
  }

  pre code {
    background: none;
    color: #e6edf3;
    padding: 0;
    font-size: 1em;
  }

  table {
    width: 100%;
    border-collapse: collapse;
    font-size: 0.75em;
  }

  th {
    background: #1f2937;
    color: #58a6ff;
    padding: 6px 10px;
    text-align: left;
    border: 1px solid #30363d;
  }

  td {
    padding: 5px 10px;
    border: 1px solid #30363d;
    color: #c9d1d9;
    vertical-align: top;
  }

  tr:nth-child(even) td { background: #161b22; }

  blockquote {
    border-left: 3px solid #58a6ff;
    background: #161b22;
    padding: 6px 14px;
    margin: 0.4em 0;
    color: #8b949e;
    font-size: 0.77em;
    border-radius: 0 6px 6px 0;
  }

  /* ── 2-column layout helper ── */
  .cols {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 20px;
    margin-top: 0.4em;
  }
  .cols-6040 {
    display: grid;
    grid-template-columns: 6fr 4fr;
    gap: 20px;
    margin-top: 0.4em;
  }
  .cols-4060 {
    display: grid;
    grid-template-columns: 4fr 6fr;
    gap: 20px;
    margin-top: 0.4em;
  }
  .col {
    min-width: 0;
  }

  .box {
    background: #161b22;
    border: 1px solid #30363d;
    border-radius: 6px;
    padding: 10px 14px;
    font-size: 0.78em;
    color: #c9d1d9;
  }

  .box-blue { border-color: #1f6feb; }
  .box-green { border-color: #238636; }
  .box-orange { border-color: #9e6a03; }

  .tag {
    display: inline-block;
    background: #1f6feb;
    color: #fff;
    padding: 1px 8px;
    border-radius: 12px;
    font-size: 0.7em;
    font-weight: 600;
    margin: 2px 2px 0 0;
  }
  .tag-green { background: #238636; }
  .tag-orange { background: #9e6a03; }
  .tag-red { background: #b91c1c; }
  .tag-purple { background: #6e40c9; }

  /* ── cover / divider ── */
  section.cover {
    display: flex;
    flex-direction: column;
    justify-content: center;
    align-items: center;
    text-align: center;
    background: linear-gradient(135deg, #0d1117 0%, #161b22 60%, #0d2045 100%);
  }
  section.cover h1 { font-size: 2.2em; border: none; }
  section.cover h2 { font-size: 1em; color: #8b949e; font-weight: 400; }
    .box{
    background: #161b22;
    border: 1px solid #30363d;
    border-radius: 6px;
    padding: 10px 14px;
    font-size: 0.78em;
    color: #c9d1d9;
    }
  section.div {
    display: flex;
    flex-direction: column;
    justify-content: center;
    background: linear-gradient(135deg, #0d1117 0%, #0d2045 100%);
  }
  section.div h1 { font-size: 2em; border: none; }
  .midl{
    display: flex;
    flex-direction: column;
    justify-content: center;
    align-items: center;
    text-align: center;
  }


  
---

<!-- _class: cover -->

# Apache Airflow DAG Showcase
## A Deep Dive into 4 Production-Grade DAGs
### Patterns · Architecture · ETL Design

---

# Topics Covered

<div class="cols">
<div class="col">

| Slides | Topic |
|--------|-------|
| 3–4 | Core Concepts: Pendulum, Hooks, XCom, Operators |
| 5–8 | CSV Staging Pipeline & Feature Engineering |
| 9–14 | JSON Ingestion & Schema Evolution |
| 15–20 | Conditional Branching & Dual-Path ETL |
| 21–24 | Trigger Rules, Error Handling & Bash Scripts |
| 25 | Cross-DAG Architecture Comparison |

</div>
<div class="col">


</div>
</div>

<br>

| Pipeline | Core Concept | Schedule |
|----------|-------------|----------|
| CSV → Staging → Postgres | Two-file staging, pandas transform, BashOperator gate | Manual |
| JSON → Schema Evolution → UPSERT | `information_schema` drift detection, dynamic ALTER TABLE | Manual |
| Live DB → Branch → Sync / Fallback | `BranchPythonOperator`, dual-path, `none_failed_min_one_success` | Every 5 min |
| Exploration & Control Flow | `AirflowFailException`, `all_failed`, `all_done`, external bash scripts | Manual |

---

# What is Apache Airflow?

<div class="cols">
<div class="col">

## Definition

**Apache Airflow** is an open-source platform for **programmatically authoring, scheduling, and monitoring workflows** as code.

Developed at Airbnb (2014), donated to the Apache Software Foundation (2019), now a top-level Apache project.

<div class="box box-blue">

**Core philosophy:** Workflows are defined as Python code — making them **versionable, testable, and collaborative** like any other software artifact.

</div>

## Key Architectural Components

| Component | Role |
|-----------|------|
| **DAG** | Directed Acyclic Graph — defines task order & dependencies |
| **Scheduler** | Parses DAGs, triggers task instances on schedule |
| **Executor** | Determines how tasks are run (Local, Celery, Kubernetes) |
| **Workers** | Processes that actually execute the tasks |
| **Web UI** | Real-time monitoring, logs, manual triggers |
| **Metadata DB** | Stores DAG state, task history, XCom, connections |

</div>
<div class="col">

## What Airflow Is — and Is Not

<div class="box box-green">

**Airflow IS:**
- A **workflow orchestrator** — sequences and monitors tasks
- A **dependency manager** — upstream/downstream task links
- A **scheduler** — cron-like or event-driven triggers
- A **monitoring layer** — logs, retries, SLAs, alerting

</div>

<div class="box box-orange">

**Airflow is NOT:**
- A data streaming platform _(use Kafka / Flink for that)_
- A data transformation engine _(use dbt / Spark for heavy transforms)_
- A general-purpose compute cluster

</div>

<br>

Airflow does not move data — it **orchestrates the tools** that do.
Each task in a DAG calls an operator (Python, Bash, SQL, HTTP…) that performs the actual work.

</div>
</div>

---

# Core Concepts — Pendulum & DAG Settings

<div class="cols">
<div class="col">

## Pendulum — Timezone-Aware Dates

```python
import pendulum

# Production (all 3 prod DAGs)
start_date=pendulum.datetime(
    2026, 2, 17, tz='Asia/Dhaka'
)

# Older naive pattern (complex_exploration)
start_date=datetime(2023, 1, 1)
```

Pendulum makes `start_date`, `data_interval_start`, and `logical_date` behave predictably across DST and tz changes. Airflow recommends it over raw `datetime`.

</div>
<div class="col">

## Shared DAG-Level Guards

```python
catchup=False
# Prevents backfill runs on deploy

max_active_runs=1
# Only on ride_request DAG —
# prevents overlapping stateful pipelines
```

<div class="box box-blue">

**schedule patterns in use:**
- `None` — manual trigger (migration DAGs)
- `timedelta(minutes=5)` — recurring (ride_request)

</div>

</div>
</div>

---

# Core Concepts — Hooks, Operators & XCom

<div class="cols-4060">
<div class="col">

## Operators Inventory

| Operator | Used In |
|----------|---------|
| `PythonOperator` | All 4 DAGs |
| `BranchPythonOperator` | ride_request, complex |
| `BashOperator` | bank_churn, complex |
| `EmptyOperator` | complex_exploration |

## PostgresHook API

```python
hook = PostgresHook(
    postgres_conn_id='my_postgres_conn'
)
hook.get_records(sql)   # list of tuples
hook.get_first(sql)     # single tuple
hook.get_conn()         # raw psycopg2 conn
```

</div>
<div class="col">

## XCom Patterns

| Method | DAG | Purpose |
|--------|-----|---------|
| `ti.xcom_push(key, val)` | Nobel, Ride | Push column list / table name |
| `ti.xcom_pull(task_ids, key)` | Nobel, Ride | Read schema info between tasks |
| `return value` | Bank Churn | Auto-push by PythonOperator |


<div class="box box-green">

**Rule of thumb:** XCom = metadata bus. Only small objects travel via XCom (column names, counts, table names). Heavy data stays on disk or DB.

</div>

![b](./imgs/xcom3.png)

</div>
</div>

---

<!-- _class: div -->

<div class="cols">
<div class="col midl">
# CSV Staging Pipeline
## Two-File Staging · Pandas Feature Engineering · Bulk Postgres Load

<span class="tag">schedule: None</span>
<span class="tag tag-green">manual trigger</span>
<span class="tag tag-orange">pandas</span>
<span class="tag tag-purple">2-file staging</span>

</div>

<div class="col">

![b](./imgs/csv_staging.png)

</div>


---

# CSV Staging — Pipeline Architecture

<div class="cols">
<div class="col">

## Linear Flow

![b](./imgs/bank_chrn.png)

<!-- <img src="./imgs/bank_chrn.png" > -->


</div>
<div class="col">

## DAG Config

```python
with DAG(
  dag_id='bank_churn_migration',
  start_date=pendulum.datetime(
      2026, 2, 17, tz='Asia/Dhaka'),
  schedule_interval=None,   # Manual only
  catchup=False,
  tags=['migration','bank_churn',
        'etl','csv_staging']
) as dag:
```

<br>

## Two-File Staging Strategy

| Stage | File | Written By | Read By |
|-------|------|-----------|---------|
| Raw | `bank_churn_raw.csv` | `extract_data` | `transform_data` |
| Processed | `bank_churn_processed.csv` | `transform_data` | `load_data` |

Each task reads/writes independently — tasks are re-runnable without re-fetching the source.

```python
STAGING_DIR = '/data'   # Docker volume
RAW_STAGING_FILE = os.path.join(
    STAGING_DIR, 'bank_churn_raw.csv')
PROCESSED_STAGING_FILE = os.path.join(
    STAGING_DIR, 'bank_churn_processed.csv')
```

</div>
</div>

---

# CSV Staging — BashOperator as a Sync Gate

<div class="cols">
<div class="col">

## The `wait_5_seconds` Task

```python
wait_task = BashOperator(
    task_id='wait_5_seconds',
    bash_command='sleep 5'
)

t1 >> t2 >> wait_task >> t3 >> t4
```

**Why notable?** A `BashOperator` used as a deliberate **delay gate** between extract and transform. Accommodates Docker volume filesystem flush latency — ensures the raw CSV is fully written to disk before the transform task reads it.

Not a workaround — it's an intentional pipeline design decision.

</div>
<div class="col">

## Feature Engineering in `transform_data`

```python
# 1. Drop PII / irrelevant cols
df = df.drop(['CustomerId', 'Surname'],
              axis=1)

# 2. Encode Gender (Male: 0, Female: 1)
df['Gender'] = df['Gender'].map(
    {'Male': 0, 'Female': 1})

# 3. Derived feature
df['Balance_Salary_Ratio'] = (
    df['Balance'] /
    (df['EstimatedSalary'] + 1)
)
```

<div class="box box-orange">

`+1` avoids division-by-zero for zero-salary rows — a subtle but important defensive check.

</div>

</div>
</div>

---

# CSV Staging — Schema Design & Bulk Load

<div class="cols">
<div class="col">

## DROP + RECREATE Pattern

```python
cur.execute(f"DROP TABLE IF EXISTS {TABLE_NAME};")
cur.execute(f"""
  CREATE TABLE {TABLE_NAME} (
    CreditScore       INT,
    Geography         TEXT,
    Gender            INT,
    Age               INT,
    Tenure            INT,
    Balance           FLOAT,
    NumOfProducts     INT,
    HasCrCard         INT,
    IsActiveMember    INT,
    EstimatedSalary   FLOAT,
    Exited            INT,
    Balance_Salary_Ratio FLOAT  -- engineered
  );
""")
```

DROP + CREATE (not `IF NOT EXISTS`) ensures schema is always current on re-run.

</div>
<div class="col">

## Bulk Load with executemany

```python
rows = [tuple(x) for x in df_processed.values]

insert_sql = f"""
    INSERT INTO {TABLE_NAME} (
        CreditScore, Geography, Gender,
        Age, Tenure, Balance,
        NumOfProducts, HasCrCard,
        IsActiveMember, EstimatedSalary,
        Exited, Balance_Salary_Ratio
    ) VALUES (%s,%s,%s,%s,%s,%s,
              %s,%s,%s,%s,%s,%s)
"""
cur.executemany(insert_sql, rows)
```

`executemany` sends all rows in a single round-trip — efficient for large datasets.

## Image Placeholder

> [INSERT: Airflow UI graph view of `bank_churn_migration` — 5-task linear pipeline]

</div>
</div>

---

<!-- _class: div -->



<div class="cols">
<div class="col midl">

# JSON Ingestion & Schema Evolution
## Drift Detection · Dynamic UPSERT · XCom Metadata Chain
<br>

<span class="tag">schedule: None</span>
<span class="tag tag-green">json_normalize</span>
<span class="tag tag-orange">schema evolution</span>
<span class="tag tag-purple">xcom chaining</span>

</div>
<div class="col">

![b](./imgs/xcom_json_drift.png)



</div>
</div>

---

# JSON Pipeline — Architecture & Evolution Strategy

<div class="cols">
<div class="col">

## 5-Task XCom Pipeline

![b](./imgs/json_gr.png)

## Declarative Config

```python
COLUMN_MAPPING = {
    'id': 'laureate_id',
    'overallMotivation': 'overall_motivation',
}
PK_COLUMNS = {'year', 'category', 'laureate_id'}
```

All renaming in one place — zero logic changes elsewhere when adding new renames.

</div>
<div class="col">

## What Changed from v3 → v4

| Feature | v3 | v4 |
|---------|----|----|
| Schema check source | Hardcoded set | `information_schema` |
| Drift action | Log only | **ALTER TABLE** |
| UPSERT columns | Static | Dynamic via XCom |
| Extra JSON cols | Ignored | Inserted |

<div class="box box-blue">

**v4 is self-healing:** it queries the actual DB schema, detects new fields in JSON, and adds them automatically — no manual DBA intervention needed.

</div>

## Composite Primary Key

```sql
PRIMARY KEY (year, category, laureate_id)
```

Prevents duplicates on re-run. The UPSERT updates existing rows using this PK.

</div>
</div>

---

# JSON Pipeline — XCom Chaining Detail

<div class="cols">
<div class="col">

## Task 2 — Push raw column list

```python
# extract_and_push_columns
df = pd.json_normalize(
    prizes_data,
    record_path=['laureates'],
    meta=['year','category','overallMotivation'],
    errors='ignore'
)
raw_columns = list(df.columns)

context['ti'].xcom_push(
    key='raw_columns',
    value=raw_columns
)
```

`pd.json_normalize` flattens the nested laureates array: one row per laureate, year/category promoted from parent object.

</div>

<div class="col">

## Task 3 → Task 4 — Chain

```python
# detect_and_evolve_schema consumes + re-publishes
raw_columns = ti.xcom_pull(
    task_ids='extract_columns',
    key='raw_columns'
)
# ... evolve schema ...
ti.xcom_push(key='extra_cols',     value=extra_cols)
ti.xcom_push(key='all_insert_cols',value=renamed_columns)

# etl_json_to_postgres consumes both
all_insert_cols = ti.xcom_pull(
    task_ids='detect_drift',
    key='all_insert_cols'
)
extra_cols = ti.xcom_pull(
    task_ids='detect_drift',
    key='extra_cols'
)
```

## Image Placeholder

> [INSERT: XCom tab showing `raw_columns` and `all_insert_cols` values in Airflow UI]

</div>
</div>

---

# JSON Pipeline — Schema Drift & Auto-Healing

<div class="cols">
<div class="col">

## Detecting Drift Against Real DB

```python
# Query ACTUAL DB columns — not a hardcoded list
rows = hook.get_records("""
    SELECT column_name
    FROM information_schema.columns
    WHERE table_name = %s
    ORDER BY ordinal_position;
""", parameters=(TABLE_NAME,))

db_columns = {row[0] for row in rows}

# What's in JSON but NOT in DB?
extra_cols = [
    c for c in renamed_columns
    if c not in db_columns
]
```

</div>
<div class="col">

## Auto-Healing: ALTER TABLE

```python
if extra_cols:
    logging.warning(
        f"SCHEMA DRIFT DETECTED! {extra_cols}"
    )
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            for col in extra_cols:
                cur.execute(f'''
                  ALTER TABLE {TABLE_NAME}
                  ADD COLUMN IF NOT EXISTS
                  "{col}" TEXT;
                ''')
        conn.commit()
```

<div class="box box-green">

`ADD COLUMN IF NOT EXISTS` is **idempotent** — safe to run multiple times. New columns default to `TEXT` (safest type, no data loss).

</div>

</div>
</div>

---

# JSON Pipeline — Dynamic UPSERT Builder

<div class="cols">
<div class="col">

## `build_upsert_sql` Helper

```python
def build_upsert_sql(
    table: str,
    columns: list,
    pk_columns: set
) -> str:
    col_list = ', '.join(
        f'"{c}"' for c in columns)
    values = ', '.join(
        ['%s'] * len(columns))
    update_set = ', '.join(
        f'"{c}" = EXCLUDED."{c}"'
        for c in columns
        if c not in pk_columns  # skip PK cols
    )
    pk_list = ', '.join(pk_columns)
    return f"""
        INSERT INTO {table} ({col_list})
        VALUES ({values})
        ON CONFLICT ({pk_list})
        DO UPDATE SET {update_set};
    """
```

</div>
<div class="col">

## Why This Is Powerful

This function is **completely column-agnostic**. Pass any list of columns and it generates correct UPSERT SQL — including any schema-evolved columns added at runtime.

No code changes for new fields ever.

## `show_data` — Dynamic Column Display

```python
# Dynamically fetch columns from DB schema
col_rows = hook.get_records("""
  SELECT column_name
  FROM information_schema.columns
  WHERE table_name = %s
  ORDER BY ordinal_position;
""", parameters=(TABLE_NAME,))
columns = [r[0] for r in col_rows]
```

Even the display task queries the DB schema dynamically — evolved columns are always shown automatically.

## Image Placeholder

> [INSERT: `detect_drift` task logs showing SCHEMA DRIFT DETECTED and ALTER TABLE statements, or `show_data` formatted table output]

</div>
</div>

---

<!-- _class: div -->

<div class="cols">
<div class="col midl">

# Conditional Branching & Dual-Path ETL
## BranchPythonOperator · Live DB Sync · Graceful Fallback

<span class="tag">schedule: timedelta(minutes=5)</span>
<span class="tag tag-green">recurring</span>
<span class="tag tag-orange">branching</span>
<span class="tag tag-red">max_active_runs=1</span>

</div>
<div class="col">

<!-- ![b](./imgs/trgr_ai.png) -->

</div>


---

# Branching ETL — Pipeline Architecture

<div class="cols">
<div class="col">

## Dual-Path Flow

![b](./imgs/pg2doc.png)

</div>
<div class="col">

## Path Decision Table

| Condition | Path | Tasks |
|-----------|------|-------|
| `ride_request` has rows | **A** | sync → etl |
| Table empty | **B** | setup → insert → verify |
| Connection fails | **B** | Graceful fallback |

## DAG Config

```python
with DAG(
  dag_id='local_2_docker',
  start_date=pendulum.datetime(
      2026, 2, 16, tz='Asia/Dhaka'),
  schedule_interval=timedelta(minutes=5),
  catchup=False,
  max_active_runs=1,   # no overlap
  tags=['etl', 'pro_demo']
) as dag:
```

`max_active_runs=1` is critical — prevents a second run from syncing while the first is still in `run_etl_logic`.

</div>
</div>

---

# Branching ETL — Decision Logic

<div class="cols">
<div class="col">

## The Branch Function

```python
def check_for_ride_requests(**kwargs):
    src_hook = PostgresHook(
        postgres_conn_id='local_conn')
    try:
        rows = src_hook.get_records(
            "SELECT 1 FROM ride_request LIMIT 1")
        if rows:
            kwargs['ti'].xcom_push(
                key='active_table',
                value='ride_request')
            return 'sync_ride_request'  # Path A
        else:
            kwargs['ti'].xcom_push(
                key='active_table',
                value='customer')
            return 'setup_db'           # Path B
    except Exception as e:
        logging.warning(f"Source failed: {e}")
        kwargs['ti'].xcom_push(
            key='active_table',
            value='customer')
        return 'setup_db'  # Graceful fallback
```

</div>
<div class="col">

## How BranchPythonOperator Works

The operator returns a `task_id` (or list of `task_id`s) to activate. All other downstream branch children are automatically **SKIPPED**.

<div class="box box-orange">

**3 scenarios → 2 paths:**
- Has data → Path A
- Empty table → Path B
- Connection error → Path B (exception caught, no crash)

The `except` block makes the branch **fault-tolerant** — an infra failure doesn't kill the DAG.

</div>

## Two PostgresHook Connections

```python
# Source: local machine Postgres
src_hook = PostgresHook(
    postgres_conn_id='local_conn')

# Destination: Docker Postgres
dest_hook = PostgresHook(
    postgres_conn_id='my_postgres_conn')
```

</div>
</div>

---

# Branching ETL — Trigger Rules at Join Points

<div class="cols">
<div class="col">

## Why `none_failed_min_one_success`

```python
task_5 = PythonOperator(
    task_id='print_report',
    python_callable=show_summary,
    trigger_rule='none_failed_min_one_success'
)
```

**The problem:** Airflow's default is `all_success`. When the branch skips Path B, `print_report` sees its parents in `SKIPPED` state and would itself be skipped.

## Trigger Rule Comparison

| Rule | Behaviour |
|------|-----------|
| `all_success` *(default)* | Fails if any parent is Skipped |
| `none_failed_min_one_success` | Runs if ≥1 parent succeeded; rest can be skipped |
| `all_done` | Runs regardless — success/fail/skip |

</div>
<div class="col">

## Path A — Dynamic Table Creation

```python
# Infer columns from live source schema
src_cur.execute(
    "SELECT * FROM ride_request LIMIT 0")
colnames = [desc[0] for desc in
            src_cur.description]

# Create table with inferred TEXT columns
col_defs = ", ".join(
    [f"{col} TEXT" for col in colnames])
dest_cur.execute(
    f"CREATE TABLE ride_request ({col_defs})")
```

No hardcoded DDL — structure is derived from the live source schema at runtime.

## Path A — ETL Transform (in-place SQL)

```python
cur.execute("""
  UPDATE ride_request
  SET status = UPPER(status),
      estimated_fare =
        (estimated_fare::DECIMAL * 2)::TEXT
""")
```

</div>
</div>

---

# Branching ETL — Final Report via XCom

<div class="cols">
<div class="col">

## Context-Aware Summary Task

```python
def show_summary(**kwargs):
    ti = kwargs['ti']
    # Reads which table was active THIS run
    active_table = ti.xcom_pull(
        task_ids='check_for_data',
        key='active_table')

    dest_hook = PostgresHook(
        postgres_conn_id='my_postgres_conn')
    rows = dest_hook.get_records(
        f"SELECT * FROM {active_table} LIMIT 10")

    print(f"PIPELINE SUMMARY (Table: {active_table}):")
    for r in rows:
        print(r)
```

The `active_table` XCom key was pushed by the **branch function at the very start** — so the final report always knows which path ran and queries the correct table.

</div>
<div class="col">

## Full Orchestration

```python
# Path definitions
ride_path = task_0 >> task_4       # sync → etl
cust_path = task_1 >> task_2 >> task_3

# Branch connects to both paths
branch_task >> [task_0, task_1]

# Final report after either path
[ride_path, cust_path] >> task_5
```

This is the cleanest part of the DAG — the orchestration block reads like a spec.

## Image Placeholders

> [INSERT: Airflow UI graph showing dual-path DAG, one path Success (green), other Skipped (pink)]

> [INSERT: XCom tab showing `active_table` = `'ride_request'` or `'customer'`]

</div>
</div>

---

<!-- _class: div -->

<div class="cols">
<div class="col">

# Trigger Rules, Error Handling & Bash Scripts
## Probabilistic Failures · 3-Way Branching · Skip Logic · External Scripts

<span class="tag">schedule: None</span>
<span class="tag tag-green">retries: 1</span>
<span class="tag tag-orange">random branching</span>
<span class="tag tag-red">AirflowFailException</span>


</div>
<div class="col">

![b](./imgs/trgr_ai.png)

</div>


---

# Control Flow — Pipeline Architecture

<div class="cols">
<div class="col">

## Multi-Layer Flow

```
start
  └─► risky_data_fetch
         ├─► handle_failure   [all_failed]
         └─► confirm_success  [all_success]
                 └─► branching_logic
                          [none_failed_min_one_success]
                       ├─► execute_path_a ─► final_join
                       ├─► execute_path_b ─► final_join
                       └─► [] (skip_all)  ─► final_join

[final_join, handle_failure] ──► final_report [all_done]
```

## What This DAG Demonstrates

| Concept | Mechanism |
|---------|-----------|
| Intentional failure | `AirflowFailException` 50% probability |
| Failure-specific handler | `trigger_rule='all_failed'` |
| 3-way branch | `BranchPythonOperator` returning `[]` |
| Skip handling | `none_failed_min_one_success` |
| Universal cleanup | `trigger_rule='all_done'` |
| External scripts | `BashOperator` reading `.sh` files |

</div>
<div class="col">

## `default_args` Pattern

```python
default_args = {
    'owner': 'khatami',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}
```

`default_args` is the **older pattern** for sharing config across all tasks. Modern DAGs prefer setting these directly on each operator or using the DAG-level `default_args` sparingly.

`retries: 1` + `retry_delay: 1min` applies to all tasks — `risky_data_fetch` will retry once before marking FAILED.

</div>
</div>

---
# exploring complex_exploration_dag
## Trigger Rules · Error Handling · Bash Scripts · Skip Logic

<span class="tag">schedule: None</span>
<span class="tag tag-green">retries: 1</span>
<span class="tag tag-orange">random branching</span>
<span class="tag tag-red">AirflowFailException</span>

---

# Complex Exploration — Risky Task & Handlers

<div class="cols">
<div class="col">

## Probabilistic Failure

```python
def risky_task_function():
    if random.random() < 0.5:
        print("Life is hard. Task failed.")
        raise AirflowFailException(
            "Intentional failure!")
    print("Task succeeded smoothly!")
```

## Exception Type Comparison

| Exception | Effect | Use Case |
|-----------|--------|----------|
| `AirflowFailException` | FAILED immediately, **no retry** | Business-level failure |
| `AirflowSkipException` | Marked SKIPPED | Conditional no-op |
| Regular `Exception` | Retried per `retries` | Infra errors |

`AirflowFailException` bypasses retries — for intentional failures where retrying is pointless.

</div>
<div class="col">

## Dual-Handler Pattern

```python
# Runs ONLY if risky_task fails
failure_handler = BashOperator(
    task_id='handle_failure',
    bash_command='echo "ALERT: cleanup..."',
    trigger_rule='all_failed',
)

# Runs ONLY if risky_task succeeds
success_notif = BashOperator(
    task_id='confirm_success',
    bash_command='echo "Proceeding..."',
    trigger_rule='all_success',
)
```

These two tasks are **mutually exclusive** — exactly one of them runs in any given DAG execution.

```python
risky_task >> [failure_handler, success_notif]
```

Both connect to the same parent but only one activates based on outcome.

</div>
</div>

---

# Complex Exploration — Three-Way Branch & Bash Scripts

<div class="cols">
<div class="col">

## Random Branching

```python
def decide_which_path():
    choice = random.choice(
        ['path_a', 'path_b', 'skip_all'])

    if choice == 'skip_all':
        return []   # Empty list = skip ALL children

    return f"execute_{choice}"
    # Returns 'execute_path_a' or 'execute_path_b'
```

<div class="box box-orange">

Returning `[]` (empty list) from `BranchPythonOperator` skips **all** downstream branch children. The branch task itself shows `SUCCESS` — only its children are `SKIPPED`.

</div>

## `final_join` — The Bridge

```python
final_join_task = EmptyOperator(
    task_id='final_join',
    trigger_rule='none_failed_min_one_success',
)
```

</div>
<div class="col">

## External Bash Script Execution

```python
SCRIPTS_DIR = os.path.join(
    os.path.dirname(__file__),
    '..', 'scripts'
)

execute_path_a = BashOperator(
    task_id='execute_path_a',
    bash_command='bash ' +
        os.path.join(SCRIPTS_DIR, 'path_a.sh')
        + ' ',  # trailing space: avoids Jinja parsing
)
```

Scripts live in `scripts/` outside the DAG file. The trailing space after `.sh` is **intentional** — it prevents Airflow's Jinja templating engine from misinterpreting the path.

## `all_done` — The Universal Finalizer

```python
reporting_task = BashOperator(
    task_id='final_report',
    bash_command='echo "DAG Run Completed."',
    trigger_rule='all_done',  # ignores success/fail/skip
)
[final_join_task, failure_handler] >> reporting_task
```

</div>
</div>

---

# Complex Exploration — Trigger Rules Full Map

<div class="cols">
<div class="col">

<!-- ## Annotated Dependency Graph -->




![b](./imgs/complx.png)




</div>
<div class="col">

## When Each Rule Fires

| Rule | Fires When |
|------|-----------|
| `all_success` | All parents succeeded |
| `all_failed` | All parents failed |
| `none_failed_min_one_success` | ≥1 success, rest can be skipped |
| `all_done` | All parents are "done" (any state) |

The path from `risky_task` to `final_report` exercises **all four rules** in a single DAG run.

## Image Placeholder

> [INSERT: Airflow graph showing a run where one branch is Success (green), one is Skipped (pink/grey), and `final_report` is Success — demonstrating `all_done`]

</div>
</div>

---

<!-- _class: div -->

# Cross-DAG Architecture Comparison
## Scheduling · Communication · Control Flow · Data Sources

---

# DAG Comparison Grid

| Feature | bank_churn | nobel_prize_v4 | local_2_docker | complex_exploration |
|---------|:---:|:---:|:---:|:---:|
| **Schedule** | None | None | 5-min | None |
| **Data Source** | CSV file | JSON file | Local Postgres | — (demo) |
| **Destination** | Docker Postgres | Docker Postgres | Docker Postgres | Bash output |
| **Branching** | No | No | 2-path | 3-path |
| **XCom** | Implicit return | Explicit push/pull | Explicit push/pull | None |
| **Schema Handling** | Explicit DDL | Dynamic evolution | Runtime-inferred | N/A |
| **Error Handling** | Exception raise | Exception raise | Graceful fallback | AirflowFailException |
| **Trigger Rules** | Default only | Default only | `none_failed_min_one` | `all_failed`, `all_done` |
| **Hooks** | 1x Postgres | 1x Postgres | 2x Postgres | None |
| **pandas** | Yes | Yes | No | No |
| **BashOperator** | Yes (sleep gate) | No | No | Yes (scripts) |
| **max_active_runs** | default | default | **1** | default |

---

# Scheduling & Pendulum — Patterns Compared

<div class="cols">
<div class="col">

## All Schedule Patterns in Use

```python
# One-shot migration DAGs
schedule_interval=None
# bank_churn_migration, Nobel Prize v4

# Recurring pipeline (5-minute heartbeat)
schedule_interval=timedelta(minutes=5)
max_active_runs=1
# local_2_docker (ride_request)

# Demo/test (also manual)
schedule_interval=None
# complex_exploration_dag
```

## Pendulum — Production vs Legacy

```python
# Production (3 of 4 DAGs)
pendulum.datetime(2026, 2, 17, tz='Asia/Dhaka')

# Older naive pattern (complex_exploration)
datetime(2023, 1, 1)
```

</div>
<div class="col">

## Key Takeaways

<div class="box box-blue">

**1. Hooks as Connection Abstraction**
`PostgresHook` everywhere — one connection ID change in the UI updates all tasks.

</div>

<div class="box box-green">

**2. XCom = Metadata Bus, Not Data Bus**
Only small values (column lists, table names, counts) travel via XCom.

</div>

<div class="box box-orange">

**3. Branching → Trigger Rule Awareness**
Every join after a branch needs `none_failed_min_one_success` to handle skipped siblings.

</div>

<div class="box">

**4. Schema Evolution as a Task** (Nobel v4)
Detecting and fixing schema drift is a pipeline task — not a manual DBA operation.

</div>

## Image Placeholder

> [INSERT: Overall architecture diagram — all 4 DAGs and their data flows from source to destination]

</div>
</div>

---

<!-- _class: cover -->

# Thank You

**4 DAGs · 1 Architecture Story**

`bank_churn_migration` · `Nobel Prize v4` · `local_2_docker` · `complex_exploration_dag`

---
*Apache Airflow · Docker · PostgreSQL · Pendulum · Pandas*
