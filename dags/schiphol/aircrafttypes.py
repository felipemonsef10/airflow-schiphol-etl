from airflow.sdk import DAG
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

import sys
import os

sys.path.append(os.path.dirname(__file__))
from utils.schiphol_auth import criar_task_auth # type: ignore
from utils.paginations import next_page
from utils.help_aircrafttypes import transform_aircrafttypes_func, load_aircrafttypes_func # type: ignore


with DAG(
    dag_id='schiphol_aircrafttypes',
    description='',
    catchup=False
) as dag:
    
    task_auth = criar_task_auth()
    
    extract_aircrafttypes = HttpOperator(
        task_id='extract_aircrafttypes',
        http_conn_id='schiphol_conn',
        endpoint='/aircrafttypes',
        method='GET',
        headers={'Accept': 'application/json', 'Authorization': "Bearer {{ ti.xcom_pull(task_ids='schiphol_auth') }}"},
        pagination_function=next_page,
        response_filter=lambda response: [r.json() for r in response],
        log_response=True
    )    
    
    transform_aircrafttypes = PythonOperator(
        task_id='transform_aircrafttypes',
        python_callable=transform_aircrafttypes_func
    )
    
    create_table = SQLExecuteQueryOperator(
        task_id='create_aircraft_table',
        conn_id='schiphol_db',
        sql='sql/create_table_aircrafttypes.sql'
    )
    
    load_aircrafttypes = PythonOperator(
        task_id='load_aircrafttypes',
        python_callable=load_aircrafttypes_func,
        op_kwargs={'conn_id': 'schiphol_db'}
    )
    
    
    task_auth >> extract_aircrafttypes >> transform_aircrafttypes >> create_table >> load_aircrafttypes # type: ignore
