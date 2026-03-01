from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

# 1. Define a python function for the PythonOperator
def say_hello():
    print("\n\n\nHello from Python! This is my first DAG.>>>>>>>>>>>>>>>>>>>> \n\n\n")


# 2. Define default arguments (settings applied to all tasks)
default_args = {
    'owner': 'me',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# 3. Instantiate the DAG
with DAG(
    dag_id='my_first_learning_dag',
    default_args=default_args,
    description='A simple tutorial DAG',
    start_date=datetime(2023, 1, 1),
    schedule='@daily',   # <--- MUST BE 'schedule', NOT 'schedule_interval'
    catchup=False,
) as dag:
    # 4. Define Tasks
    
    # Task 1: Runs a terminal command
    task_a = BashOperator(
        task_id='print_date',
        bash_command='date',
    )

    # Task 2: Runs the python function we defined above
    task_b = PythonOperator(
        task_id='hello_python',
        python_callable=say_hello,
    )

    # Task 3: Another bash command
    task_c = BashOperator(
        task_id='finished',
        bash_command='\n\n\n\n echo "Workflow finished!>>>>>>>>\n\n\n"',
    )

    # 5. Define Dependencies (The most important part!)
    # This means: Run A, then B, then C
    task_a >> task_b >> task_c