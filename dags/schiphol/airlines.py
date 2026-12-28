from airflow.sdk import DAG
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

import sys
import os

sys.path.append(os.path.dirname(__file__))
from utils.schiphol_auth import criar_task_auth
from utils.paginations import next_page
from utils.help_airlines import transform_airlines_func, load_airlines_func # type: ignore


with DAG(
    dag_id='schiphol_airlines',
    description='',
    catchup=False
) as dag:
    
    task_auth = criar_task_auth()
    
    extract_airlines = HttpOperator(
        task_id='extract_airlines',
        http_conn_id='schiphol_conn',
        endpoint='/airlines',
        method='GET',
        headers={'Accept': 'application/json', 'Authorization': "Bearer {{ ti.xcom_pull(task_ids='schiphol_auth') }}"},
        pagination_function=next_page,
        response_filter=lambda response: [r.json() for r in response],
        log_response=True
    )
    
    transform_airlines = PythonOperator(
        task_id='transform_airlines',
        python_callable=transform_airlines_func
    )
    
    create_table = SQLExecuteQueryOperator(
        task_id='create_airline_table',
        conn_id='schiphol_db',
        sql='sql/create_table_airlines.sql'
    )
    
    load_airlines = PythonOperator(
        task_id='load_airlines',
        python_callable=load_airlines_func,
        op_kwargs={'conn_id': 'schiphol_db'}
    )
    
    task_auth >> extract_airlines >> transform_airlines >> create_table >> load_airlines # type: ignore