
import io
import pendulum

from airflow.sdk import dag, task
from airflow.sdk.bases.hook import BaseHook
from databricks.sdk import WorkspaceClient


@dag(
    dag_id="databricks_volume_write_test",
    description="Testa a escrita do Airflow no Unity Catalog Volume",
    schedule=None,
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["databricks", "unity-catalog", "diagnostico"],
)
def databricks_volume_write_test():

    @task
    def upload_test_file():

        conn = BaseHook.get_connection("databricks_default")

        if not conn.host or not conn.password:
            raise ValueError(
                "Host ou token não configurado na conexão Databricks."
            )

        client = WorkspaceClient(
            host=conn.host,
            token=conn.password,
        )

        directory = (
            "/Volumes/workspace/default/raw_landing/products"
        )

        destination = (
            f"{directory}/_airflow_write_test.txt"
        )

        content = (
            "Teste de integracao Airflow -> Databricks\n"
            "Upload realizado utilizando o Databricks SDK.\n"
        )

        # Envia o arquivo para o Unity Catalog Volume
        client.files.upload(
            file_path=destination,
            contents=io.BytesIO(content.encode("utf-8")),
            overwrite=True,
        )

        # Lista os arquivos do diretório para confirmar o envio
        files = client.files.list_directory_contents(
            directory_path=directory
        )

        uploaded_file = next(
            (file for file in files if file.path == destination),
            None,
        )

        if uploaded_file is None:
            raise FileNotFoundError(
                f"Arquivo não encontrado após upload: {destination}"
            )

        print("=" * 50)
        print("UPLOAD E VALIDACAO REALIZADOS COM SUCESSO!")
        print(f"Destino: {destination}")
        print(f"Tamanho: {uploaded_file.file_size} bytes")
        print("=" * 50)

        return destination

    upload_test_file()


databricks_volume_write_test()

