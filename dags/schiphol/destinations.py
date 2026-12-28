from airflow.sdk import DAG
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

import sys
import os

sys.path.append(os.path.dirname(__file__))
from utils.schiphol_auth import criar_task_auth
from utils.paginations import next_page
from utils.help_destinations import transform_destinations_func, load_destinations_func # type: ignore

from pendulum import datetime, duration

with DAG(
    dag_id='schiphol_destinations',
    description='Processo de ETL para dados de destinos',
    tags=['ETL', 'Schiphol'],
    start_date=datetime(2026, 12, 27),
    schedule='50 02 * * *',
    default_args={
        'retries': 3,
        'retry_delay': duration(seconds=60)
    },
    catchup=False
) as dag:
    
    task_auth = criar_task_auth()
    
    extract_destinations = HttpOperator(
        task_id='extract_destinations',
        http_conn_id='schiphol_conn',
        endpoint='/destinations',
        method='GET',
        headers={'Accept': 'application/json', 'Authorization': "Bearer {{ ti.xcom_pull(task_ids='schiphol_auth') }}"},
        pagination_function=next_page,
        response_filter=lambda response: [r.json() for r in response],
        log_response=True
    )
    
    transform_destinations = PythonOperator(
        task_id='transform_destinations',
        python_callable=transform_destinations_func
    )
    
    create_table = SQLExecuteQueryOperator(
        task_id='create_destination_table',
        conn_id='schiphol_db',
        sql='sql/create_table_destinations.sql'
    )
    
    load_destinations = PythonOperator(
        task_id='load_destinations',
        python_callable=load_destinations_func,
        op_kwargs={'conn_id': 'schiphol_db'}
    )
    
    task_auth >> extract_destinations >> transform_destinations >> create_table >> load_destinations # type: ignore