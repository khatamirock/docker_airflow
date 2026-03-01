
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
import logging
import pendulum
import os
import pandas as pd

from airflow.operators.bash import BashOperator

# --- CONFIG ---


 
CSV_FILE_NAME = 'Bank_Churn_raw.csv'
TABLE_NAME = 'bank_churn'
POSTGRES_CONN_ID = 'my_postgres_conn'
STAGING_DIR = '/data'
RAW_STAGING_FILE = os.path.join(STAGING_DIR, 'bank_churn_raw.csv')
PROCESSED_STAGING_FILE = os.path.join(STAGING_DIR, 'bank_churn_processed.csv')


def get_csv_path():
    # We use the centralized /data mount for everything (source and staging)
    return os.path.join(STAGING_DIR, CSV_FILE_NAME)



def create_table_task():
    logging.info(f"Creating table {TABLE_NAME} if not exists...")
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    create_sql = f"""
        CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
            CreditScore INT,
            Geography TEXT,
            Gender INT,
            Age INT,
            Tenure INT,
            Balance FLOAT,
            NumOfProducts INT,
            HasCrCard INT,
            IsActiveMember INT,
            EstimatedSalary FLOAT,
            Exited INT,
            Balance_Salary_Ratio FLOAT
        );
    """
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            # We recreate or clear for this specific migration to match new schema
            cur.execute(f"DROP TABLE IF EXISTS {TABLE_NAME};")
            cur.execute(create_sql)
            conn.commit()
    logging.info(f"Table {TABLE_NAME} ready with preprocessed schema.")


# --- ETL FUNCTIONS ---

def extract_data_task():
    file_path = get_csv_path()
    logging.info(f"Extracting data from {file_path}...")
    
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"CSV file not found at {file_path}")

    # Use standard pandas read_csv
    df = pd.read_csv(file_path)
    logging.info(f"Extracted {len(df)} rows. Saving to raw staging: {RAW_STAGING_FILE}")
    
    # Ensure staging dir exists
    os.makedirs(STAGING_DIR, exist_ok=True)
    df.to_csv(RAW_STAGING_FILE, index=False)


def transform_data_task():
    logging.info(f"Reading raw data from staging: {RAW_STAGING_FILE}")
    df = pd.read_csv(RAW_STAGING_FILE)
    
    logging.info(f"Transforming {len(df)} rows...")
    
    # 1. Drop irrelevant columns
    df = df.drop(['CustomerId', 'Surname'], axis=1)
    
    # 2. Encode Gender (Male: 0, Female: 1)
    df['Gender'] = df['Gender'].map({'Male': 0, 'Female': 1})
    
    # 3. Feature Engineering: Balance to Salary Ratio
    df['Balance_Salary_Ratio'] = df['Balance'] / (df['EstimatedSalary'] + 1)
    
    # Reorder columns
    cols = [
        'CreditScore', 'Geography', 'Gender', 'Age', 'Tenure', 'Balance', 
        'NumOfProducts', 'HasCrCard', 'IsActiveMember', 'EstimatedSalary', 
        'Exited', 'Balance_Salary_Ratio'
    ]
    df = df[cols]
    
    logging.info(f"Transformation complete. Saving to processed staging: {PROCESSED_STAGING_FILE}")
    df.to_csv(PROCESSED_STAGING_FILE, index=False)


def load_data_task():
    logging.info(f"Reading processed data from staging: {PROCESSED_STAGING_FILE}")
    df_processed = pd.read_csv(PROCESSED_STAGING_FILE)
    
    rows = [tuple(x) for x in df_processed.values]
    logging.info(f"Loading {len(rows)} preprocessed rows into database...")

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    insert_sql = f"""
        INSERT INTO {TABLE_NAME} (
            CreditScore, Geography, Gender, Age, Tenure, Balance, 
            NumOfProducts, HasCrCard, IsActiveMember, EstimatedSalary, 
            Exited, Balance_Salary_Ratio
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """
    
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.executemany(insert_sql, rows)
            conn.commit()
            
    logging.info(f"Successfully loaded data into {TABLE_NAME}.")


# --- DAG DEFINITION ---
with DAG(
    dag_id='bank_churn_migration',
    start_date=pendulum.datetime(2026, 2, 17, tz='Asia/Dhaka'),
    schedule_interval=None,
    catchup=False,
    tags=['migration', 'bank_churn', 'professional', 'etl', 'csv_staging']
) as dag:

    t1 = PythonOperator(
        task_id='create_table',
        python_callable=create_table_task
    )

    t2 = PythonOperator(
        task_id='extract_data',
        python_callable=extract_data_task
    )

    wait_task = BashOperator(
        task_id='wait_5_seconds',
        bash_command='sleep 5'
    )


    t3 = PythonOperator(
        task_id='transform_data',
        python_callable=transform_data_task
    )

    t4 = PythonOperator(
        task_id='load_data',
        python_callable=load_data_task
    )

    t1 >> t2 >> wait_task >> t3 >> t4




