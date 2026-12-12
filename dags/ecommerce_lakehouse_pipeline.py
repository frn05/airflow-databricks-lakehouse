
import io
import json
import re

import pendulum
import requests

from airflow.sdk import dag, task, get_current_context
from airflow.sdk.bases.hook import BaseHook
from airflow.providers.databricks.operators.databricks import (
    DatabricksSubmitRunOperator,
)
from databricks.sdk import WorkspaceClient


# ============================================================
# CONFIGURACOES
# ============================================================

API_URL = "https://dummyjson.com/products"

BASE_VOLUME_PATH = (
    "/Volumes/workspace/default/raw_landing/products"
)

NOTEBOOK_BRONZE = (
    "/Workspace/Users/frnrocha10@gmail.com/"
    "airflow_databricks_lakehouse/01_bronze_products"
)

NOTEBOOK_SILVER = (
    "/Workspace/Users/frnrocha10@gmail.com/"
    "airflow_databricks_lakehouse/02_silver_products"
)

NOTEBOOK_GOLD = (
    "/Workspace/Users/frnrocha10@gmail.com/"
    "airflow_databricks_lakehouse/03_gold_products"
)

DATABRICKS_CONN_ID = "databricks_default"


# ============================================================
# DAG PRINCIPAL
# ============================================================

@dag(
    dag_id="ecommerce_lakehouse_pipeline",
    description=(
        "Pipeline completo: DummyJSON -> Raw -> Bronze -> Silver -> Gold"
    ),
    schedule=None,
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=[
        "ecommerce",
        "data-engineering",
        "databricks",
        "lakehouse",
    ],
)
def ecommerce_lakehouse_pipeline():

    # --------------------------------------------------------
    # ETAPA 1 - EXTRACAO E INGESTAO NO RAW
    # --------------------------------------------------------

    @task(
        retries=2,
        retry_delay=pendulum.duration(minutes=2),
    )
    def extract_and_upload_products():

        context = get_current_context()

        ingestion_date = context["ds"]
        airflow_run_id = context["run_id"]

        ingestion_id = re.sub(
            r"[^A-Za-z0-9_-]",
            "_",
            airflow_run_id,
        )

        print("Iniciando extracao da DummyJSON...")

        response = requests.get(
            API_URL,
            params={"limit": 0},
            timeout=30,
        )
        response.raise_for_status()

        api_data = response.json()

        if not isinstance(api_data.get("products"), list):
            raise ValueError(
                "A resposta da API nao contem uma lista valida de produtos."
            )

        products = api_data["products"]

        if not products:
            raise ValueError(
                "A API retornou uma lista vazia de produtos."
            )

        if len(products) != api_data.get("total"):
            raise ValueError(
                "A quantidade extraida nao corresponde ao total informado pela API."
            )

        extracted_at = pendulum.now("UTC").to_iso8601_string()

        payload = {
            "metadata": {
                "source": "DummyJSON API",
                "endpoint": API_URL,
                "entity": "products",
                "ingestion_date": ingestion_date,
                "extracted_at_utc": extracted_at,
                "airflow_run_id": airflow_run_id,
                "ingestion_id": ingestion_id,
                "record_count": len(products),
            },
            "data": api_data,
        }

        json_content = json.dumps(
            payload,
            ensure_ascii=False,
            indent=2,
        ).encode("utf-8")

        print(f"Produtos extraidos: {len(products)}")

        # Conexao com Databricks
        conn = BaseHook.get_connection(
            DATABRICKS_CONN_ID
        )

        if not conn.host or not conn.password:
            raise ValueError(
                "A conexao databricks_default nao possui host ou token configurado."
            )

        client = WorkspaceClient(
            host=conn.host,
            token=conn.password,
        )

        # Particao por data
        partition_directory = (
            f"{BASE_VOLUME_PATH}/"
            f"ingestion_date={ingestion_date}"
        )

        existing_partitions = (
            client.files.list_directory_contents(
                directory_path=BASE_VOLUME_PATH
            )
        )

        partition_exists = any(
            entry.path.rstrip("/") == partition_directory
            and entry.is_directory
            for entry in existing_partitions
        )

        if not partition_exists:
            client.files.create_directory(
                directory_path=partition_directory
            )

        # Subpasta por execucao
        run_directory = (
            f"{partition_directory}/"
            f"run_id={ingestion_id}"
        )

        existing_runs = (
            client.files.list_directory_contents(
                directory_path=partition_directory
            )
        )

        run_directory_exists = any(
            entry.path.rstrip("/") == run_directory
            and entry.is_directory
            for entry in existing_runs
        )

        if not run_directory_exists:
            client.files.create_directory(
                directory_path=run_directory
            )

        # Upload do JSON
        destination = (
            f"{run_directory}/products.json"
        )

        client.files.upload(
            file_path=destination,
            contents=io.BytesIO(json_content),
            overwrite=True,
        )

        # Validacao do upload
        uploaded_files = (
            client.files.list_directory_contents(
                directory_path=run_directory
            )
        )

        uploaded_file = next(
            (
                file
                for file in uploaded_files
                if file.path.rstrip("/") == destination
            ),
            None,
        )

        if uploaded_file is None:
            raise FileNotFoundError(
                f"O arquivo nao foi encontrado apos o upload: {destination}"
            )

        print("Upload realizado e validado.")
        print(f"Destino: {destination}")

        return {
            "entity": "products",
            "record_count": len(products),
            "ingestion_date": ingestion_date,
            "ingestion_id": ingestion_id,
            "destination": destination,
        }

    # --------------------------------------------------------
    # ETAPA 2 - SUBMISSAO MULTI-TASK NO DATABRICKS SERVERLESS
    # --------------------------------------------------------

    databricks_lakehouse = DatabricksSubmitRunOperator(
        task_id="run_databricks_lakehouse",
        databricks_conn_id=DATABRICKS_CONN_ID,
        run_name="ecommerce_lakehouse_pipeline",

        performance_target="STANDARD",
        timeout_seconds=7200,

        tasks=[
            {
                "task_key": "bronze",
                "notebook_task": {
                    "notebook_path": NOTEBOOK_BRONZE,
                    "base_parameters": {
                        "raw_path": (
                            "{{ ti.xcom_pull("
                            "task_ids='extract_and_upload_products'"
                            ")['destination'] }}"
                        )
                    },
                },
            },
            {
                "task_key": "silver",
                "depends_on": [
                    {
                        "task_key": "bronze",
                    }
                ],
                "notebook_task": {
                    "notebook_path": NOTEBOOK_SILVER,
                },
            },
            {
                "task_key": "gold",
                "depends_on": [
                    {
                        "task_key": "silver",
                    }
                ],
                "notebook_task": {
                    "notebook_path": NOTEBOOK_GOLD,
                },
            },
        ],
    )

    # --------------------------------------------------------
    # ORQUESTRACAO AIRFLOW
    # --------------------------------------------------------

    ingestion = extract_and_upload_products()

    ingestion >> databricks_lakehouse


ecommerce_lakehouse_pipeline()
