# Schiphol ETL com Apache Airflow

Pipeline que coleta diariamente dados de voos, companhias aéreas, destinos e aeronaves da API pública do Aeroporto de Schiphol (Amsterdã) e os carrega em um banco PostgreSQL, com orquestração no Apache Airflow 3.

**Tecnologias:** Python, Apache Airflow 3.1 (CeleryExecutor), PostgreSQL 16, Redis, Docker Compose

## Como funciona

```mermaid
flowchart LR
    API["API pública de Schiphol"]
    subgraph DAG["Cada DAG de extração"]
        direction LR
        A["Autenticação OAuth 2.0"] --> B["Extração paginada"] --> C["Transformação"] --> D["Criação da tabela"] --> E["Carga em lote"]
    end
    API --> B
    E --> DB[("PostgreSQL<br/>schiphol_db")]
```

| DAG | O que faz | Tabela | Chave usada na carga |
| --- | --- | --- | --- |
| `schiphol_create_database` | Cria o banco `schiphol_db` (execução manual, uma única vez) | | |
| `schiphol_flights` | Voos do dia: horários, portão, terminal, rota e status | `flights` | `id` do voo na API |
| `schiphol_airlines` | Companhias aéreas | `airlines` | `iata`, `icao`, `nvls` |
| `schiphol_destinations` | Destinos: nome, cidade e país | `destinations` | `iata` |
| `schiphol_aircrafttypes` | Tipos de aeronave | `aircrafttypes` | `iata_main`, `iata_sub`, `description` |

As quatro DAGs de extração rodam todos os dias às 02:50 UTC, com 3 novas tentativas em caso de falha.

### Decisões técnicas

- **Carga idempotente:** reexecutar uma DAG não duplica registros. `flights` e `destinations` atualizam a linha existente (`ON CONFLICT DO UPDATE`); `airlines` e `aircrafttypes` mantêm a que já existe (`ON CONFLICT DO NOTHING`).
- **Paginação pela própria API:** a extração segue o link `rel="next"` do cabeçalho `Link` até a última página.
- **Datas em UTC:** os horários dos voos são convertidos para UTC e gravados como `TIMESTAMPTZ`.
- **Credenciais fora do código:** o `client_id` e o `client_secret` ficam em variáveis do Airflow.

## Como executar

### Pré-requisitos

- Docker com Docker Compose, com pelo menos 4 GB de memória disponíveis
- Um `client_id` e um `client_secret` da API de voos: crie uma aplicação no [portal de desenvolvedores de Schiphol](https://developer.schiphol.nl/) e assine a API pública de voos

### 1. Suba o ambiente

```bash
git clone https://github.com/felipemonsef10/airflow-schiphol-etl.git
cd airflow-schiphol-etl
echo "AIRFLOW_UID=$(id -u)" > .env
docker compose up -d --build
```

A interface do Airflow fica em <http://localhost:8080> (usuário `airflow`, senha `airflow`). As senhas do `docker-compose.yaml` servem apenas para uso local.

### 2. Cadastre as credenciais e as conexões

Substitua os dois primeiros valores pelas suas credenciais:

```bash
docker compose exec airflow-scheduler /entrypoint airflow variables set schiphol_client_id "SEU_CLIENT_ID"
docker compose exec airflow-scheduler /entrypoint airflow variables set schiphol_client_secret "SEU_CLIENT_SECRET"

docker compose exec airflow-scheduler /entrypoint airflow connections add schiphol_auth \
  --conn-type http --conn-host "https://api.auth.schiphol.nl"

docker compose exec airflow-scheduler /entrypoint airflow connections add schiphol_conn \
  --conn-type http --conn-host "https://api.schiphol.nl/public/public-flights/v4"

docker compose exec airflow-scheduler /entrypoint airflow connections add postgresql_conn \
  --conn-type postgres --conn-host postgres --conn-port 5432 \
  --conn-login airflow --conn-password airflow --conn-schema airflow

docker compose exec airflow-scheduler /entrypoint airflow connections add schiphol_db \
  --conn-type postgres --conn-host postgres --conn-port 5432 \
  --conn-login airflow --conn-password airflow --conn-schema schiphol_db
```

### 3. Execute as DAGs

1. Na interface, ative e execute `schiphol_create_database` uma única vez.
2. Ative as outras quatro DAGs. Elas passam a rodar no horário agendado e também podem ser disparadas manualmente.

### 4. Consulte os dados

```bash
docker compose exec postgres psql -U airflow -d schiphol_db
```

Exemplo: companhias com mais partidas programadas.

```sql
SELECT a.name AS companhia, COUNT(*) AS partidas
FROM flights f
JOIN airlines a ON a.iata = f.prefix_iata AND a.icao = f.prefix_icao
WHERE f.flight_direction = 'D'
  AND f.flight_name = f.main_flight  -- desconsidera voos em codeshare
GROUP BY a.name
ORDER BY partidas DESC
LIMIT 10;
```

## Estrutura do projeto

```text
├── dags/schiphol/
│   ├── flights.py, airlines.py, destinations.py, aircrafttypes.py   # DAGs de extração
│   ├── schiphol_database.py                                         # criação do banco
│   ├── sql/                                                         # definição das tabelas
│   └── utils/                                                       # autenticação, paginação, transformação e carga
├── scripts/airflow-init.sh                                          # inicialização do ambiente
├── requirements/requirements.txt
├── Dockerfile
└── docker-compose.yaml
```

## Limitações e próximos passos

- Os voos são coletados uma vez, no início do dia, então os horários reais de pouso e decolagem ainda não estão disponíveis para a maior parte deles. O próximo passo é coletar também o dia anterior.
- Adicionar testes automatizados e integração contínua.
- Criar uma camada analítica, com indicadores como atraso por companhia e por destino.
