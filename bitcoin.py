from datetime import datetime, timedelta, timezone

import requests
from airflow.sdk import dag, task
from google.cloud import bigquery

from aula07 import fim_utc

TABELA_DESTINO = "exercicio-7.2-ANDERSON-DE-PAIVA-OLIVEIRA"


@dag(dag_id=TABELA_DESTINO, schedule=None, catchup=False)
def pipeline():
    @task
    def extrair():
        resposta = requests.get(
            "https://api.coingecko.com/api/v3/coins/bitcoin/market_chart",
            params={"vs_currency": "usd", "days": 8, "precision": 6},
            timeout=5,
        )
        resposta.raise_for_status()
        return resposta.json()

    @task
    def transformar(dados):
        fim = fim_utc()
        inicio = fim - timedelta(days=7)
        por_dia = {}
        for instante, preco in sorted(dados["prices"]):
            dia = datetime.fromtimestamp(instante / 1000, timezone.utc).date()
            if inicio <= dia < fim:
                por_dia[dia.isoformat()] = preco
        linhas = []
        for dia, preco in por_dia.items():
            linhas.append({"dia": dia, "preco_usd": preco})
        return linhas

    @task
    def publicar(linhas):
        client = bigquery.Client(
            project="idp-airflow-lab-2026",
            location="us-central1"
        )
        job_config = bigquery.LoadJobConfig(
            write_disposition="WRITE_TRUNCATE"
        )
        job = client.load_table_from_json(
            linhas, TABELA_DESTINO, job_config=job_config
        )
        job.result()

    dados = extrair()
    linhas = transformar(dados)
    publicar(linhas)


pipeline()
