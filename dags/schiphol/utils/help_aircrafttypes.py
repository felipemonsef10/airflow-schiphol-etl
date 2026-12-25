from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance
from airflow.exceptions import AirflowException
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values
# import json


def transform_aircrafttypes_func(ti: RuntimeTaskInstance):
    resultados = []
    aircrafttypes: list[dict] = []
    
    pages: list[dict] = ti.xcom_pull(task_ids='extract_aircrafttypes', key='return_value')
    for page in pages:
        aircrafttypes.extend(page['aircraftTypes'])
        
    for aircraft in aircrafttypes:
        resultados.append(
            {
                'iataMain': str(aircraft.get('iataMain', '') or '').upper(),
                'iataSub': str(aircraft.get('iataSub', '') or '').upper(),
                'description': str(aircraft.get('longDescription', '') or '').upper(),
            }
        )
    
    return resultados


def load_aircrafttypes_func(conn_id: str, **context):
    ti: RuntimeTaskInstance = context.get('ti', '')
    
    rows: list[dict] = (
        ti.xcom_pull(task_ids='transform_aircrafttypes', key='return_value') or []
    )
    
    if not rows:
        print('Transform não retornou linhas. Encerrado sem load.')
        return
        
    values = []
    
    for row in rows:
        iata_main = row.get('iataMain', '')
        iata_sub = row.get('iataSub', '')
        description = row.get('description', '')
        
        values.append((iata_main, iata_sub, description))
    
    if not values:
        raise AirflowException('Após validação, não há linhas válidas para inserir.')
    
    hook = PostgresHook(postgres_conn_id=conn_id)
    
    sql = """
        INSERT INTO aircrafttypes (iata_main, iata_sub, description)
        VALUES %s
        ON CONFLICT (iata_main, iata_sub, description)
        DO NOTHING;
    """
    
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            execute_values(cur, sql, values, page_size=1000)
    
    
    return len(values)