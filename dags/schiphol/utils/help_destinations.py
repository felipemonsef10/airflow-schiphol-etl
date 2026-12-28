from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance
from airflow.exceptions import AirflowException
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values


def transform_destinations_func(ti: RuntimeTaskInstance):
    resultados = []
    destinations: list[dict] = []
    
    pages: list[dict] = ti.xcom_pull(task_ids='extract_destinations', key='return_value')
    for page in pages:
        destinations.extend(page['destinations'])
        
    for destination in destinations:
        name = destination.get('publicName', '')
        if name:
            name = str(name.get('english', '') or '')
        
        resultados.append(
            {
                'name': name,
                'country': str(destination.get('country', '') or '').upper(),
                'city': str(destination.get('city', '') or '').upper(),
                'iata': str(destination.get('iata', '') or '').upper(),
            }
        )
    
    return resultados


def load_destinations_func(conn_id: str, ti: RuntimeTaskInstance):
    # ti: RuntimeTaskInstance = context.get('ti', '')
    
    rows: list[dict] = (
        ti.xcom_pull(task_ids='transform_destinations', key='return_value') or []
    )
    
    if not rows:
        print('Transform não retornou linhas. Encerrado sem load.')
        return
        
    por_iata = {}

    for row in rows:
        name = row.get('name', '')
        city = row.get('city', '')
        country = row.get('country', '')
        iata = row.get('iata', '')

        if not iata:
            continue

        por_iata[iata] = (name, city, country, iata)

    values = list(por_iata.values())
    
    if not values:
        raise AirflowException('Após validação, não há linhas válidas para inserir.')
    
    hook = PostgresHook(postgres_conn_id=conn_id)
    
    sql = """
        INSERT INTO destinations (name, city, country, iata)
        VALUES %s
        ON CONFLICT (iata) DO UPDATE SET
            name = EXCLUDED.name,
            city = EXCLUDED.city,
            country = EXCLUDED.country;
    """
    
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            execute_values(cur, sql, values, page_size=1000)
    
    
    return len(values)