"""
Atividade 02 - Airflow Distribuído

Pipeline distribuído para captura de dados da FakeStore API.

Objetivos:
- Capturar Users, Products e Carts.
- Executar as três capturas em paralelo.
- Persistir os dados no PostgreSQL.
- Utilizar TaskFlow API.
- Utilizar XCom automático somente para pequenos metadados.
- Identificar o worker Celery responsável por cada task.
- Simular processamento de 20 segundos para permitir testes de carga
  e autoscaling.

Arquitetura:

    capture_users --------\
                           \
    capture_products --------> consolidate_results
                           /
    capture_carts --------/

As três tasks de captura são independentes e podem ser executadas
simultaneamente por workers Celery diferentes.
"""

import json
import socket
import time

import pendulum
import psycopg2
import requests

from airflow.decorators import dag, task


# ---------------------------------------------------------------------------
# Configurações gerais
# ---------------------------------------------------------------------------

LOCAL_TZ = pendulum.timezone("America/Sao_Paulo")

FAKESTORE_BASE_URL = "https://fakestoreapi.com"

POSTGRES_CONFIG = {
    "host": "airflow-postgres",
    "port": 5432,
    "database": "airflow",
    "user": "airflow",
    "password": "airflow",
}

PROCESSING_TIME_SECONDS = 20


# ---------------------------------------------------------------------------
# Funções auxiliares
# ---------------------------------------------------------------------------

def fetch_endpoint(endpoint: str) -> list:
    """
    Consulta um endpoint da FakeStore API e devolve o JSON recebido.
    """

    url = f"{FAKESTORE_BASE_URL}/{endpoint}"

    print(f"[API] Consultando: {url}")

    response = requests.get(
        url,
        timeout=30,
    )

    response.raise_for_status()

    data = response.json()

    print(f"[API] {len(data)} registros recebidos de {endpoint}.")

    return data


def persist_records(table_name: str, records: list) -> int:
    """
    Persiste os registros no schema marketplace do PostgreSQL.

    Cada objeto retornado pela FakeStore API é armazenado como JSONB.
    A chave primária combina:
        source_id + dag_run_id

    Isso permite executar várias DAG Runs simultaneamente sem que
    uma execução sobrescreva a evidência de outra execução.
    """

    from airflow.operators.python import get_current_context

    context = get_current_context()
    dag_run_id = context["run_id"]

    connection = psycopg2.connect(**POSTGRES_CONFIG)

    try:
        with connection:
            with connection.cursor() as cursor:

                cursor.execute(
                    "CREATE SCHEMA IF NOT EXISTS marketplace;"
                )

                cursor.execute(
                    f"""
                    CREATE TABLE IF NOT EXISTS marketplace.{table_name} (
                        source_id BIGINT NOT NULL,
                        dag_run_id VARCHAR(250) NOT NULL,
                        payload JSONB NOT NULL,
                        captured_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        worker VARCHAR(255) NOT NULL,
                        PRIMARY KEY (source_id, dag_run_id)
                    );
                    """
                )

                hostname = socket.gethostname()

                for record in records:
                    source_id = record.get("id")

                    cursor.execute(
                        f"""
                        INSERT INTO marketplace.{table_name}
                            (
                                source_id,
                                dag_run_id,
                                payload,
                                worker
                            )
                        VALUES (%s, %s, %s::jsonb, %s)
                        ON CONFLICT (source_id, dag_run_id)
                        DO UPDATE SET
                            payload = EXCLUDED.payload,
                            captured_at = NOW(),
                            worker = EXCLUDED.worker;
                        """,
                        (
                            source_id,
                            dag_run_id,
                            json.dumps(record),
                            hostname,
                        ),
                    )

        print(
            f"[POSTGRES] {len(records)} registros persistidos "
            f"em marketplace.{table_name}."
        )

        return len(records)

    finally:
        connection.close()


def capture_and_persist(endpoint: str, table_name: str) -> dict:
    """
    Executa o ciclo da task:

    API -> processamento simulado -> PostgreSQL.

    O retorno contém somente metadados pequenos e será armazenado
    automaticamente em XCom pelo TaskFlow.
    """

    hostname = socket.gethostname()

    started_at = pendulum.now(LOCAL_TZ)

    print("=" * 70)
    print(f"[CAPTURE] Endpoint : {endpoint}")
    print(f"[CAPTURE] Worker   : {hostname}")
    print(f"[CAPTURE] Início   : {started_at.to_datetime_string()}")
    print("=" * 70)

    records = fetch_endpoint(endpoint)

    print(
        f"[CAPTURE] Simulando processamento por "
        f"{PROCESSING_TIME_SECONDS} segundos..."
    )

    time.sleep(PROCESSING_TIME_SECONDS)

    persisted = persist_records(
        table_name=table_name,
        records=records,
    )

    finished_at = pendulum.now(LOCAL_TZ)

    print("=" * 70)
    print(f"[CAPTURE] Endpoint  : {endpoint}")
    print(f"[CAPTURE] Worker    : {hostname}")
    print(f"[CAPTURE] Registros : {persisted}")
    print(f"[CAPTURE] Fim       : {finished_at.to_datetime_string()}")
    print("=" * 70)

    # Apenas informações pequenas são retornadas.
    # O conjunto completo de registros NÃO trafega via XCom.
    return {
        "endpoint": endpoint,
        "table": f"marketplace.{table_name}",
        "records": persisted,
        "worker": hostname,
        "started_at": started_at.isoformat(),
        "finished_at": finished_at.isoformat(),
    }


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------

@dag(
    dag_id="atividade02_fakestore_distributed",
    description=(
        "Atividade 02 - Captura distribuída da FakeStore API "
        "utilizando CeleryExecutor"
    ),
    schedule=None,
    start_date=pendulum.datetime(
        2026,
        1,
        1,
        tz=LOCAL_TZ,
    ),
    catchup=False,
    max_active_runs=10,
    tags=[
        "atividade02",
        "fakestore",
        "celery",
        "distribuido",
    ],
)
def fakestore_distributed_pipeline():

    # -----------------------------------------------------------------------
    # Capturas
    #
    # Não existe dependência entre elas.
    # Portanto, o scheduler pode colocar as três na fila simultaneamente.
    # -----------------------------------------------------------------------

    @task
    def capture_users() -> dict:
        return capture_and_persist(
            endpoint="users",
            table_name="users",
        )

    @task
    def capture_products() -> dict:
        return capture_and_persist(
            endpoint="products",
            table_name="products",
        )

    @task
    def capture_carts() -> dict:
        return capture_and_persist(
            endpoint="carts",
            table_name="carts",
        )

    # -----------------------------------------------------------------------
    # Consolidação
    #
    # Os argumentos abaixo são XComArgs.
    # O TaskFlow cria automaticamente as dependências:
    #
    # capture_users ------\
    # capture_products -----> consolidate_results
    # capture_carts ------/
    #
    # Recebemos apenas pequenos metadados, nunca os datasets completos.
    # -----------------------------------------------------------------------

    @task
    def consolidate_results(
        users: dict,
        products: dict,
        carts: dict,
    ) -> dict:

        results = [users, products, carts]

        print("=" * 70)
        print("[RESUMO] PIPELINE FAKESTORE CONCLUÍDO")
        print("=" * 70)

        total_records = 0
        workers = set()

        for result in results:
            print(
                f"[RESUMO] {result['endpoint']:8} | "
                f"{result['records']:3} registros | "
                f"worker: {result['worker']}"
            )

            total_records += result["records"]
            workers.add(result["worker"])

        print("-" * 70)
        print(f"[RESUMO] Total de registros : {total_records}")
        print(f"[RESUMO] Workers utilizados : {len(workers)}")

        for worker in sorted(workers):
            print(f"[RESUMO] - {worker}")

        print("=" * 70)

        return {
            "status": "success",
            "total_records": total_records,
            "workers_used": sorted(workers),
        }

    # -----------------------------------------------------------------------
    # Construção do grafo utilizando TaskFlow
    # -----------------------------------------------------------------------

    users_result = capture_users()
    products_result = capture_products()
    carts_result = capture_carts()

    consolidate_results(
        users=users_result,
        products=products_result,
        carts=carts_result,
    )


fakestore_distributed_pipeline()