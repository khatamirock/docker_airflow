from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.exceptions import AirflowSkipException, AirflowFailException
from datetime import datetime, timedelta
import random
import os

# Define the directory where scripts are located
# This assumes 'scripts' is at the same level as 'dags' or similar structure
SCRIPTS_DIR = os.path.join(os.path.dirname(__file__), '..', 'scripts')


def decide_which_path():

    choice = random.choice(['path_a', 'path_b', 'skip_all'])
    
    if choice == 'skip_all':
        print("Decided to skip everything downstream of this branch point.")
        # Returning an empty list or a non-existent task ID skips downstream tasks 
        # that aren't handling 'skipped' status.
        return [] 
    
    print(f"Randomly chosen path: {choice}")
    return f"execute_{choice}"

def risky_task_function():
    if random.random() < 0.5:
        print("Life is hard. Task failed successfully.")
        raise AirflowFailException("Intentional failure for demonstration!")
    print("Task succeeded smoothly!")

default_args = {
    'owner': 'khatami',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    'complex_exploration_dag',
    default_args=default_args,
    description='Demonstrating Bran ching, Skipping, Trigger Rules, and Error Handling',
    schedule_interval=None,
    catchup=False,
    tags=['example', 'branching', 'error_handling', 'bash'],
) as dag:

    start_task = EmptyOperator(
        task_id='start',
    )

    # --- SECTION: Error Handling ---
    # This task might fail.
    risky_task = PythonOperator(
        task_id='risky_data_fetch',
        python_callable=risky_task_function,
    )

    # Runs ONLY if the risky task fails. useful for cleanup or notifications.
    failure_handler = BashOperator(
        task_id='handle_failure',
        bash_command='echo "ALERT: The risky task failed! Running emergency cleanup..."',
        trigger_rule='all_failed', # Only runs if parents failed
    )

    # Runs ONLY if the risky task succeeds.
    success_notif = BashOperator(
        task_id='confirm_success',
        bash_command='echo "Success! Proceeding to branching logic."',
        trigger_rule='all_success', # This is the default but explicit here
    )

    # --- SECTION: Branching and Skipping ---
    branch_task = BranchPythonOperator(
        task_id='branching_logic',
        python_callable=decide_which_path,
        trigger_rule='none_failed_min_one_success', # Wait for success_notif
    )

    # Path A: Executes a bash script from a file
    execute_path_a = BashOperator(
        task_id='execute_path_a',
        bash_command='bash ' + os.path.join(SCRIPTS_DIR, 'path_a.sh') + ' ',
    )

    # Path B: Executes another bash script from a file
    execute_path_b = BashOperator(
        task_id='execute_path_b',
        bash_command='bash ' + os.path.join(SCRIPTS_DIR, 'path_b.sh') + ' ',
    )

    # Join task for the branches
    # Trigger rule 'none_failed_min_one_success' is key here:
    # It allows the DAG to continue even though one path was SKIPPED.
    final_join_task = EmptyOperator(
        task_id='final_join',
        trigger_rule='none_failed_min_one_success',
    )

    # --- Dependencies ---
    start_task >> risky_task
    risky_task >> [failure_handler, success_notif]
    
    # Branch only starts if we had success
    success_notif >> branch_task
    
    branch_task >> [execute_path_a, execute_path_b]
    
    execute_path_a >> final_join_task
    execute_path_b >> final_join_task

    # Always runs if the flow reaches here (either branch worked or we handled failure)

    # But wait, if parents are skipped, 'all_done' still fires when they are "done" skipping.
    reporting_task = BashOperator(
        task_id='final_report',
        bash_command='echo "DAG Run Completed. Reporting Status..."',
        trigger_rule='all_done',     # Using 'all_done' means it doesn't care about success/failure/skip of parents
    )
    
    [final_join_task, failure_handler] >> reporting_task

