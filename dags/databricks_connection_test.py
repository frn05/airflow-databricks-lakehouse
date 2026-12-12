
import pendulum

from airflow.sdk import dag, task
from airflow.sdk.bases.hook import BaseHook
from databricks.sdk import WorkspaceClient


@dag(
    dag_id="databricks_connection_test",
    description="Testa a autenticacao entre Airflow e Databricks",
    schedule=None,
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["databricks", "diagnostico"],
)
def databricks_connection_test():

    @task
    def test_databricks_authentication():

        conn = BaseHook.get_connection("databricks_default")

        if not conn.host or not conn.password:
            raise ValueError(
                "Host ou token nao configurado na conexao Databricks."
            )

        client = WorkspaceClient(
            host=conn.host,
            token=conn.password,
        )

        user = client.current_user.me()

        print("=" * 50)
        print("CONEXAO COM DATABRICKS ESTABELECIDA!")
        print(f"Workspace: {conn.host}")
        print(f"Usuario: {user.user_name}")
        print("=" * 50)

        return "Autenticacao Databricks realizada com sucesso."

    test_databricks_authentication()


databricks_connection_test()
