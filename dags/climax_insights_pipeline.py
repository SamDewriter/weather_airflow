from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta
import sys, os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))
from weather_pipeline import (fetch_weather,
            transform_weather, load_to_db)


default_args = {
    'owner': 'mubbysani',
    'depends_on_past': False,
    'start_date': datetime(2024, 6, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

with DAG(
         dag_id='climax_insights_pipeline',
         tags=['climax', 'weather', 'daily'],
         default_args=default_args,
         schedule_interval='@daily',
         catchup=False) as dag:

    start = EmptyOperator(task_id='start')

    extract = PythonOperator(
        task_id='extract_weather',
        python_callable=fetch_weather
    )

    transform = PythonOperator(
        task_id='transform_weather',
        python_callable=transform_weather
    )

    load = PythonOperator(
        task_id='load_to_db',
        python_callable=load_to_db
    )

    end = EmptyOperator(task_id='end')

    start >> extract >> transform >> load >> end


