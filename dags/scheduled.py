import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import timedelta

# Define the local timezone
local_tz = pendulum.timezone("Asia/Dhaka")

# Default arguments
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': pendulum.datetime(2026, 2, 15, 18, 20, tz=local_tz),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
dag = DAG(
    'dagger',
    default_args=default_args,
    description='A simple DAG that runs at 6:55 PM',
    schedule='47 16 * * *',  
    catchup=False,  #CHECK URSELF>>>>>>>>>>>>>>>>>>>.
)

# Define a simple task
task1 = BashOperator(
    task_id='hello_task',
    bash_command='echo "Hello! Running at 5pm on $(date)"',
    dag=dag,
)

# You can add more tasks and set dependencies
task2 = BashOperator(
    task_id='completion_task',
    bash_command='echo "Task completed successfully!"',
    dag=dag,
)

# Set task dependencies
task1 >> task2