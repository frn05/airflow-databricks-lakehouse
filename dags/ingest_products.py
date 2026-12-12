
import json
import io
import re
import pendulum
import requests

from airflow.sdk import dag, task, get_current_context
from airflow.sdk.bases.hook import BaseHook
from databricks.sdk import WorkspaceClient


API_URL = "https://dummyjson.com/products"

BASE_VOLUME_PATH = (
    "/Volumes/workspace/default/raw_landing/products"
)


@dag(
    dag_id="ingest_products",
    description="Extrai produtos da DummyJSON e preserva cada execucao no Raw",
    schedule=None,
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["ingestion", "bronze", "products", "databricks"],
)
def ingest_products():

    @task
    def extract_and_upload_products():

        context = get_current_context()

        # 1. Identificacao da execucao
        ingestion_date = context["ds"]
        airflow_run_id = context["run_id"]

        # Remove caracteres especiais para utilizar o identificador no caminho
        ingestion_id = re.sub(
            r"[^A-Za-z0-9_-]",
            "_",
            airflow_run_id,
        )

        print("=" * 60)
        print("INICIANDO INGESTAO DE PRODUTOS")
        print(f"Data logica: {ingestion_date}")
        print(f"Run ID: {airflow_run_id}")
        print(f"Ingestion ID: {ingestion_id}")
        print("=" * 60)

        # 2. Extracao da API
        response = requests.get(
            API_URL,
            params={"limit": 0},
            timeout=30,
        )

        response.raise_for_status()

        api_data = response.json()

        if not isinstance(api_data.get("products"), list):
            raise ValueError(
                "Resposta da API nao possui uma lista valida de produtos."
            )

        products = api_data["products"]

        if not products:
            raise ValueError(
                "A API nao retornou nenhum produto."
            )

        if len(products) != api_data.get("total"):
            raise ValueError(
                "Quantidade de produtos recebida diferente do total informado pela API."
            )

        print(f"Produtos extraidos: {len(products)}")

        # 3. Metadados da ingestao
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

        # 4. Serializacao JSON
        json_content = json.dumps(
            payload,
            ensure_ascii=False,
            indent=2,
        ).encode("utf-8")

        # 5. Autenticacao Databricks
        conn = BaseHook.get_connection("databricks_default")

        if not conn.host or not conn.password:
            raise ValueError(
                "Host ou token nao configurado na conexao Databricks."
            )

        client = WorkspaceClient(
            host=conn.host,
            token=conn.password,
        )

        # 6. Criacao da estrutura de diretorios
        partition_directory = (
            f"{BASE_VOLUME_PATH}/ingestion_date={ingestion_date}"
        )

        existing_partitions = client.files.list_directory_contents(
            directory_path=BASE_VOLUME_PATH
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

            print(f"Particao criada: {partition_directory}")

        # Cada execucao possui seu proprio diretorio
        run_directory = (
            f"{partition_directory}/run_id={ingestion_id}"
        )

        existing_runs = client.files.list_directory_contents(
            directory_path=partition_directory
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

            print(f"Diretorio da execucao criado: {run_directory}")

        # 7. Upload do arquivo JSON
        destination = f"{run_directory}/products.json"

        client.files.upload(
            file_path=destination,
            contents=io.BytesIO(json_content),
            overwrite=True,
        )

        print(f"Arquivo enviado: {destination}")

        # 8. Validacao do upload
        uploaded_files = client.files.list_directory_contents(
            directory_path=run_directory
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
                f"Arquivo nao encontrado apos upload: {destination}"
            )

        print("=" * 60)
        print("INGESTAO CONCLUIDA COM SUCESSO!")
        print(f"Registros: {len(products)}")
        print(f"Data logica: {ingestion_date}")
        print(f"Ingestion ID: {ingestion_id}")
        print(f"Arquivo: {destination}")
        print(f"Tamanho: {uploaded_file.file_size} bytes")
        print("=" * 60)

        return {
            "entity": "products",
            "record_count": len(products),
            "ingestion_date": ingestion_date,
            "ingestion_id": ingestion_id,
            "destination": destination,
        }

    extract_and_upload_products()


ingest_products()
