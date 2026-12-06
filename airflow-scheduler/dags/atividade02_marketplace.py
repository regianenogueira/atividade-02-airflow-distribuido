"""
Atividade 02 - Ingestão do marketplace (FakeStore API -> Postgres, camada bronze).

Captura Users, Products e Carts em PARALELO e grava no banco "marketplace".
Cada captura espera SEGUNDOS_SIMULADOS para simular processamento pesado
(é isso que gera fila quando há muitas execuções ao mesmo tempo).
"""
import socket
import time

import pendulum
import requests
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import Json

API = "https://fakestoreapi.com"
SEGUNDOS_SIMULADOS = 20

UPSERT = """
    INSERT INTO bronze.api_raw (entidade, id, payload, dag_run_id, ingerido_em)
    VALUES (%s, %s, %s, %s, now())
    ON CONFLICT (entidade, id) DO UPDATE
       SET payload     = EXCLUDED.payload,
           dag_run_id  = EXCLUDED.dag_run_id,
           ingerido_em = now()
"""


def _capturar(entidade: str, run_id: str) -> dict:
    worker = socket.gethostname()
    print(f"[{entidade.upper()}] iniciando no worker {worker}")

    resp = requests.get(f"{API}/{entidade}", timeout=30)
    resp.raise_for_status()
    registros = resp.json()
    print(f"[{entidade.upper()}] {len(registros)} registros recebidos da API")

    time.sleep(SEGUNDOS_SIMULADOS)  # simula o processamento

    hook = PostgresHook(postgres_conn_id="marketplace_db")
    conn = hook.get_conn()
    try:
        with conn, conn.cursor() as cur:  # o "with conn" faz o commit
            for r in registros:
                cur.execute(UPSERT, (entidade, r["id"], Json(r), run_id))
    finally:
        conn.close()

    print(f"[{entidade.upper()}] gravado no banco pelo worker {worker}")
    # XCom automático pelo return: só metadados pequenos, nunca o payload.
    return {"entidade": entidade, "registros": len(registros), "worker": worker}


@dag(
    dag_id="atividade02_marketplace",
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
    schedule="0 6 * * *",      # todo dia às 06:00 (horário de São Paulo)
    catchup=False,
    max_active_runs=10,        # permite várias execuções simultâneas (pico)
    default_args={"retries": 2, "retry_delay": pendulum.duration(seconds=15)},
    tags=["atividade02", "celery", "bronze"],
)
def atividade02_marketplace():

    @task
    def capturar_users(run_id=None):
        return _capturar("users", run_id)

    @task
    def capturar_products(run_id=None):
        return _capturar("products", run_id)

    @task
    def capturar_carts(run_id=None):
        return _capturar("carts", run_id)

    @task
    def resumo(users: dict, products: dict, carts: dict):
        itens = [users, products, carts]
        for i in itens:
            print(f"{i['entidade']:9s} -> {i['registros']:3d} registros | worker {i['worker']}")
        return {"total": sum(i["registros"] for i in itens),
                "workers": sorted({i["worker"] for i in itens})}

    # As 3 capturas não dependem entre si, então rodam em paralelo.
    # A dependência com o resumo sai da própria chamada das funções (TaskFlow).
    resumo(capturar_users(), capturar_products(), capturar_carts())


atividade02_marketplace()