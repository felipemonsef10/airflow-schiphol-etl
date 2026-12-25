from airflow import DAG
from airflow.providers.http.operators.http import HttpOperator
import json


def criar_task_auth(task_id: str = "schiphol_auth") -> HttpOperator:
    return HttpOperator(
        task_id=task_id,
        http_conn_id="schiphol_auth",  # Sua conexão cadastrada no Airflow
        endpoint="/oauth/token",
        method="POST",
        data={
            "client_id": "{{ var.value.schiphol_client_id }}",
            "client_secret": "{{ var.value.schiphol_client_secret }}",
            "grant_type": "client_credentials",
            'audience': 'https://api.schiphol.nl/public',
        },
        # Extrai apenas o token da resposta JSON para salvar no XCom
        response_filter=lambda response: response.json().get('access_token', ''),
        log_response=False,  # Evita vazar o token nos logs do Airflow
    )