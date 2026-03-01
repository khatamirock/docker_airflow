from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
import logging
import pendulum 

# --- FUNCTIONS ---

def check_for_ride_requests(**kwargs):
    logging.info("Checking for data in 'ride_request' table in local database.")
    src_hook = PostgresHook(postgres_conn_id='local_conn')
    
    try:
        # We try to check the table. If it doesn't exist or connection fails, we catch the error.
        rows = src_hook.get_records("SELECT 1 FROM ride_request LIMIT 1")
        
        if rows:
            logging.info("Found data. Path A: sync_ride_request -> run_etl_logic.")
            kwargs['ti'].xcom_push(key='active_table', value='ride_request')
            return 'sync_ride_request'
        else:
            logging.info("No data found. Path B: setup_db -> insert_data -> verify_source.")
            kwargs['ti'].xcom_push(key='active_table', value='customer')
            return 'setup_db'
            
    except Exception as e:
        logging.warning(f"Source read failed (potential missing table or connection issue): {e}")
        logging.info("Redirecting to Path B (setup_db) gracefully.")
        kwargs['ti'].xcom_push(key='active_table', value='customer')
        return 'setup_db'


def sync_ride_requests():
    logging.info("Step 0: Extracting 'ride_request' from local jet_fast DB to Docker.")
    src_hook = PostgresHook(postgres_conn_id='local_conn')
    dest_hook = PostgresHook(postgres_conn_id='my_postgres_conn')

    try:
        rows = src_hook.get_records("SELECT * FROM ride_request")
        # Branched logic ensures rows exists, but keeping safety check
        if not rows:
            logging.info("No data found in local 'ride_request' table.")
            return "No rows to move."
        
        with src_hook.get_conn() as src_conn:
            with src_conn.cursor() as src_cur:
                src_cur.execute("SELECT * FROM ride_request LIMIT 0")
                colnames = [desc[0] for desc in src_cur.description]
                logging.info(f"Descriptions from local: {src_cur.description} \n\n\n")
        
        with dest_hook.get_conn() as dest_conn:
            with dest_conn.cursor() as dest_cur:
                dest_cur.execute("SELECT EXISTS (SELECT FROM information_schema.tables WHERE table_name = 'ride_request')")
                exists = dest_cur.fetchone()[0]
                
                if not exists:
                    logging.info("Table 'ride_request' does not exist in Docker. Creating generic table.")
                    col_defs = ", ".join([f"{col} TEXT" for col in colnames])
                    dest_cur.execute(f"CREATE TABLE ride_request ({col_defs})")
                else:
                    dest_cur.execute("DELETE FROM ride_request")
                
                placeholders = ", ".join(["%s"] * len(colnames))
                insert_query = f"INSERT INTO ride_request ({', '.join(colnames)}) VALUES ({placeholders})"
                dest_cur.executemany(insert_query, rows)
                dest_conn.commit()
                
        logging.info(f"Successfully moved {len(rows)} ride_request rows.")
        return f"Moved {len(rows)} rows."

    except Exception as e:
        logging.error(f"Error during ride_request sync: {str(e)}")
        raise

def createdb():
    logging.info("Step 1: Creating table 'customer' in source if missing.")
    hook = PostgresHook(postgres_conn_id='my_postgres_conn')
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE TABLE IF NOT EXISTS customer (name VARCHAR(50), amount INT)")
            conn.commit()

def write_data():
    logging.info("Step 2: Clearing old and inserting new sample data.")
    hook = PostgresHook(postgres_conn_id='my_postgres_conn')
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM customer")
            data = [('John', 100), ('Jane', 200), ('Bob', 300), ('Alice', 450)]
            for row in data:
                cur.execute("INSERT INTO customer (name, amount) VALUES (%s, %s)", row)
            conn.commit()
    return len(data) 

def validate_data(**kwargs):
    logging.info("Step 3: Validating records match.")
    ti = kwargs['ti']
    expected_count = ti.xcom_pull(task_ids='insert_data')
    
    hook = PostgresHook(postgres_conn_id='my_postgres_conn')
    actual_count = hook.get_first("SELECT COUNT(*) FROM customer")[0]
    
    if actual_count == expected_count:
        logging.info(f"Check PASSED: Found {actual_count} rows.")
    else:
        raise ValueError(f"Check FAILED: Expected {expected_count} but found {actual_count}")

def transform_and_move_task():
    logging.info("Step 4: Transforming 'ride_request' (status -> UPPER, estimated_fare * 2).")
    hook = PostgresHook(postgres_conn_id='my_postgres_conn')
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            # Executing UPDATE on the Docker database directly
            cur.execute("UPDATE ride_request SET status = UPPER(status), estimated_fare = (estimated_fare::DECIMAL * 2)::TEXT")
            
            row_count = cur.rowcount
            conn.commit()
    return f"Updated {row_count} rows: status -> CAPS, estimated_fare doubled."


def show_summary(**kwargs):
    ti = kwargs['ti']
    active_table = ti.xcom_pull(task_ids='check_for_data', key='active_table')
    dest_hook = PostgresHook(postgres_conn_id='my_postgres_conn')
    
    print("-----------------------------------------")
    print(f"PIPELINE SUMMARY (Table: {active_table}):")
    
    if active_table:
        print(f"\n--- DATA FROM '{active_table}' TABLE ---")
        try:
            # Query the table identified by XCom
            rows = dest_hook.get_records(f"SELECT * FROM {active_table} LIMIT 10")
            for r in rows:
                print(r)
        except Exception as e:
            print(f"Error reading '{active_table}': {e}")
    else:
        print("No active table identified via XCom.")
    print("-----------------------------------------")

# --- DAG DEFINITION ---



with DAG(
    dag_id='local_2_docker',
    start_date=pendulum.datetime(2026, 2, 16, tz='Asia/Dhaka'),
    schedule_interval=timedelta(minutes=5),
    catchup=False,
    max_active_runs=1,
    tags=['etl', 'pro_demo']
) as dag:

    branch_task = BranchPythonOperator(
        task_id='check_for_data',
        python_callable=check_for_ride_requests
    )

    task_0 = PythonOperator(task_id='sync_ride_request', python_callable=sync_ride_requests)
    task_1 = PythonOperator(
        task_id='setup_db', 
        python_callable=createdb,
        trigger_rule='none_failed_min_one_success'
    )
    task_2 = PythonOperator(task_id='insert_data', python_callable=write_data)
    task_3 = PythonOperator(task_id='verify_source', python_callable=validate_data)
    task_4 = PythonOperator(task_id='run_etl_logic', python_callable=transform_and_move_task)
    task_5 = PythonOperator(
        task_id='print_report', 
        python_callable=show_summary,
        trigger_rule='none_failed_min_one_success'
    )

    # --- ORCHESTRATION ---

    # Define the Path Sequences
    ride_path = task_0 >> task_4      # sync -> etl
    cust_path = task_1 >> task_2 >> task_3  # setup -> insert -> verify

    # Connect everything using branching
    branch_task >> [task_0, task_1]
    [ride_path, cust_path] >> task_5  # Final report runs after either path
