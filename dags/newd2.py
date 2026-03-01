
from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime


def get_datas():
    psqlcmd = PostgresHook(postgres_conn_id='my_postgres_conn')
    conn = psqlcmd.get_conn()

    custor = conn.cursor()
    custor.execute("SELECT * FROM customer")
    rows = custor.fetchall()
    print(rows)
    custor.close()
    conn.close()
    return rows

def create_tbl():
    conn = PostgresHook(postgres_conn_id='my_postgres_conn')
    conn = conn.get_conn()
    custor = conn.cursor()
    custor.execute("CREATE TABLE IF NOT EXISTS customer (name VARCHAR(50), amount INT)")
    conn.commit()
    custor.close()
    conn.close()


def input_data():
    psqlcmd = PostgresHook(postgres_conn_id='my_postgres_conn')
    conn = psqlcmd.get_conn()

    custor = conn.cursor()
    custor.execute("INSERT INTO customer (name, amount) VALUES ('John', 100),('Jane', 200),('Bob', 300),('Alice', 400),('Mike', 500)")
    conn.commit()
    custor.close()
    conn.close()



with DAG(
    dag_id='get_data_dag',
    start_date=datetime(2023, 1, 1),
    schedule='@daily',
    catchup=False,
) as dag:

    task_b = PythonOperator(
        task_id='input_data',
        python_callable=input_data,
    )
    task_c = PythonOperator(
        task_id='create_tbl',
        python_callable=create_tbl,
    )    
    task_a = PythonOperator(
        task_id='get_datas',
        python_callable=get_datas,
    )



task_c >> task_b >> task_a 



