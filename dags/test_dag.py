from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

def test():
    print("SLSS Airflow Working")

with DAG(
    dag_id="slss_test_dag",
    start_date=datetime(2025,1,1),
    schedule="@daily",
    catchup=False
) as dag:

    task1 = PythonOperator(
        task_id="test_task",
        python_callable=test
    )
