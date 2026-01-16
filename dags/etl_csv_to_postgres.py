from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.dummy import DummyOperator
from airflow.operators.bash import BashOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.models import Variable
import pandas as pd
import logging

logger = logging.getLogger(__name__)

default_args = {
    'owner': 'your_name',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='etl_csv_to_postgres_advanced',
    default_args=default_args,
    description='Advanced ETL: CSV → Postgres Staging → Transform → Analytics',
    schedule_interval='@daily',
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=['etl', 'postgres', 'advanced'],
    max_active_runs=1,
) as dag:

    start = DummyOperator(task_id='start')

    # Task 1: Load CSV (simulated – replace with real source)
    @task
    def load_csv():
        # Example: load from file or API
        file_path = Variable.get("csv_file_path", default_var="/opt/airflow/dags/data/sample.csv")
        df = pd.read_csv(file_path)
        logger.info(f"Loaded {len(df)} rows from CSV")
        return df.to_json(orient='records')

    load_task = load_csv(task_id='load_csv')

    # Task 2: Create staging table (idempotent)
    create_staging = PostgresOperator(
        task_id='create_staging_table',
        postgres_conn_id='postgres_default',
        sql="""
        CREATE TABLE IF NOT EXISTS staging_sales (
            id SERIAL PRIMARY KEY,
            date DATE,
            product VARCHAR(100),
            quantity INT,
            price DECIMAL(10,2)
        );
        TRUNCATE staging_sales;  -- idempotent
        """,
    )

    # Task 3: Insert data from XCom
    @task
    def insert_to_staging(ti=None):
        data = ti.xcom_pull(task_ids='load_csv')
        df = pd.read_json(data)
        # In real: use PostgresHook.copy_from or bulk insert
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        hook = PostgresHook(postgres_conn_id='postgres_default')
        hook.insert_rows(
            table='staging_sales',
            rows=df.values.tolist(),
            target_fields=['date', 'product', 'quantity', 'price'],
        )
        logger.info("Data inserted to staging")

    insert_task = insert_to_staging(task_id='insert_to_staging')

    # Task 4: Transform & UPSERT to final table
    transform = PostgresOperator(
        task_id='transform_and_upsert',
        postgres_conn_id='postgres_default',
        sql="""
        CREATE TABLE IF NOT EXISTS analytics_sales (
            product VARCHAR(100) PRIMARY KEY,
            total_quantity BIGINT,
            total_revenue DECIMAL(15,2),
            avg_price DECIMAL(10,2),
            last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );

        INSERT INTO analytics_sales (product, total_quantity, total_revenue, avg_price)
        SELECT 
            product,
            SUM(quantity) AS total_quantity,
            SUM(quantity * price) AS total_revenue,
            AVG(price) AS avg_price
        FROM staging_sales
        GROUP BY product
        ON CONFLICT (product) DO UPDATE SET
            total_quantity = EXCLUDED.total_quantity,
            total_revenue = EXCLUDED.total_revenue,
            avg_price = EXCLUDED.avg_price,
            last_updated = CURRENT_TIMESTAMP;
        """,
    )

    # Task 5: Validation sensor (advanced – wait for external condition)
    validation_sensor = ExternalTaskSensor(
        task_id='wait_for_external_validation',
        external_dag_id='external_quality_check_dag',
        external_task_id='validate_data',
        timeout=3600,
        poke_interval=60,
        mode='reschedule',
    )

    # Branching (advanced): if high revenue, send alert
    @task.branch
    def branch_high_revenue(ti=None):
        # Pull from previous task or DB
        revenue = ti.xcom_pull(task_ids='transform_and_upsert', key='total_revenue')
        if revenue > 100000:
            return 'send_alert'
        return 'end'

    branch_task = branch_high_revenue(task_id='branch_high_revenue')

    alert = BashOperator(
        task_id='send_alert',
        bash_command='echo "High revenue detected! Total: {{ task_instance.xcom_pull(task_ids="transform_and_upsert", key="total_revenue") }}" | mail -s "Airflow Alert" your@email.com',
    )

    end = DummyOperator(task_id='end')

    # Dependencies
    start >> load_task >> create_staging >> insert_task >> transform >> validation_sensor >> branch_task
    branch_task >> [alert, end]
    alert >> end