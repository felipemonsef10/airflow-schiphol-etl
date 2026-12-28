from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance
from airflow.exceptions import AirflowException
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values


def transform_airlines_func(ti: RuntimeTaskInstance):
    resultados = []
    airlines: list[dict] = []
    
    pages: list[dict] = ti.xcom_pull(task_ids='extract_airlines', key='return_value')
    for page in pages:
        airlines.extend(page['airlines'])
        
    for airline in airlines:
        resultados.append(
            {
                'iata': str(airline.get('iata', '') or '').upper(),
                'icao': str(airline.get('icao', '') or '').upper(),
                'nvls': str(airline.get('nvls', '') or ''),
                'name': str(airline.get('publicName', '') or ''),
            }
        )
    
    return resultados


def load_airlines_func(conn_id: str, ti: RuntimeTaskInstance):
    # ti: RuntimeTaskInstance = context.get('ti', '')
    
    rows: list[dict] = (
        ti.xcom_pull(task_ids='transform_airlines', key='return_value') or []
    )
    
    if not rows:
        print('Transform não retornou linhas. Encerrado sem load.')
        return
        
    values = []
    
    for row in rows:
        iata = row.get('iata', '')
        icao = row.get('icao', '')
        nvls = row.get('nvls', '')
        name = row.get('name', '')
        
        values.append((iata, icao, nvls, name))
    
    if not values:
        raise AirflowException('Após validação, não há linhas válidas para inserir.')
    
    hook = PostgresHook(postgres_conn_id=conn_id)
    
    sql = """
        INSERT INTO airlines (iata, icao, nvls, name)
        VALUES %s
        ON CONFLICT (iata, icao, nvls)
        DO NOTHING;
    """
    
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            execute_values(cur, sql, values, page_size=1000)
    
    
    return len(values)