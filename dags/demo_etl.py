
from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime


# 1. Define the SQL to create a dummy table in Postgres (Source - Docker)
CREATE_SOURCE_TABLE_SQL = """
    CREATE TABLE IF NOT EXISTS customer_source (
        id SERIAL PRIMARY KEY,
        name VARCHAR(50),
        amount INT
    );
"""

# 2. Define SQL to insert fake data into Postgres (Docker)
INSERT_SOURCE_DATA_SQL = """
    INSERT INTO customer_source (name, amount) VALUES 
    ('Alice', 100),
    ('Bob', 250),
    ('Charlie', 50);
"""

# 3. Python function to Move Data from Docker Postgres to Local Windows Postgres
def move_data_function():
    # A. CONNECT TO SOURCE (Postgres in Docker)
    src_hook = PostgresHook(postgres_conn_id='my_postgres_conn')
    src_conn = src_hook.get_conn()
    src_cursor = src_conn.cursor()
    
    # Extract data
    src_cursor.execute("SELECT name, amount FROM customer_source")
    results = src_cursor.fetchall()
    
    # B. CONNECT TO DESTINATION (Postgres on Windows)
    # This uses the connection you just made in the UI
    dest_hook = PostgresHook(postgres_conn_id='local_conn')
    dest_conn = dest_hook.get_conn()
    dest_cursor = dest_conn.cursor()
    
    # Create target table on Windows if it doesn't exist
    dest_cursor.execute("""
        CREATE TABLE IF NOT EXISTS customer_report (
            name VARCHAR(50),
            amount INT
        )
    """)
    
    # Load data into local Postgres
    print(f"Moving {len(results)} rows to local Postgres...")
    for row in results:
        # Note: we use %s for Postgres placeholders, not ? (which is for SQLite)
        dest_cursor.execute("INSERT INTO customer_report (name, amount) VALUES (%s, %s)", row)
        
    dest_conn.commit()
    
    # Close connections
    dest_conn.close()
    src_conn.close()

# 4. Define the DAG
with DAG(
    dag_id='postgres_to_local_demo',
    start_date=datetime(2023, 1, 1),
    schedule=None, # <--- MUST BE 'schedule', NOT 'schedule_interval'
    catchup=False
) as dag:


    # Task 1: Create Table in Docker Postgres
    create_table = SQLExecuteQueryOperator(
        task_id='create_docker_table',
        conn_id='my_postgres_conn',
        sql=CREATE_SOURCE_TABLE_SQL
    )

    # Task 2: Insert Dummy Data into Docker Postgres
    insert_data = SQLExecuteQueryOperator(
        task_id='insert_dummy_data',
        conn_id='my_postgres_conn',
        sql=INSERT_SOURCE_DATA_SQL
    )

    # Task 3: The ETL (Extract from Docker -> Load to Windows)
    etl_task = PythonOperator(
        task_id='move_data_to_local_postgres',
        python_callable=move_data_function
    )

    # Set the order
    create_table >> insert_data >> etl_task