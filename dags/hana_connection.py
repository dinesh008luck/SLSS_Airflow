from datetime import datetime

from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.operators.python import PythonOperator
from hdbcli import dbapi


def test_hana_connection():

    print("Step 1 - Loading Airflow Connection")

    conn = BaseHook.get_connection("sap_hana")

    print("Step 2 - Connection Found")
    print(f"Host = {conn.host}")
    print(f"Port = {conn.port}")
    print(f"User = {conn.login}")

    print("Step 3 - Connecting to HANA")

    connection = dbapi.connect(
        address=conn.host,
        port=int(conn.port),
        user=conn.login,
        password=conn.password,
    )

    print("Step 4 - HANA Connected")

    cursor = connection.cursor()

    print("Step 5 - Running Query")

    cursor.execute("SELECT CURRENT_USER FROM DUMMY")

    result = cursor.fetchone()

    print("Step 6 - Query Completed")

    test_query = """
	SELECT *
	FROM CRD7
	LIMIT 1
	"""

    df = pd.read_sql(test_query, hana)
    print(df)

    print(result)

    cursor.close()
    connection.close()


with DAG(
    dag_id="test_hana_connection",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["SAP", "HANA"],
) as dag:

    PythonOperator(
        task_id="test_hana_connection",
        python_callable=test_hana_connection,
    )
