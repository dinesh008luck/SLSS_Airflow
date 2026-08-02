from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook

from datetime import datetime
from hdbcli import dbapi
from sqlalchemy import create_engine, text
from urllib.parse import quote_plus
import pandas as pd


HANA_CONN_ID = "sap_hana"
POSTGRES_CONN_ID = "postgres_slss"


ITEM_GROUP_QUERY = """
SELECT
    T0."ItmsGrpCod" AS "ItmsGrpCod",
    T0."ItmsGrpNam" AS "ItmsGrpNam",
    T0."U_GRPPRFIX" AS "U_GRPPRFIX"
FROM "SLSS_LIVE"."OITB" T0
"""


TRANSFORM_ITEM_GROUP_SQL = """
TRUNCATE TABLE sap.item_group_master;

INSERT INTO sap.item_group_master (
    item_group_code,
    item_group_name,
    group_prefix
)
SELECT
    NULLIF(TRIM("ItmsGrpCod"), '')::INTEGER,
    "ItmsGrpNam",
    "U_GRPPRFIX"
FROM sap.item_group_staging;
"""


def get_postgres_engine():
    pg_conn = BaseHook.get_connection(POSTGRES_CONN_ID)

    user = quote_plus(pg_conn.login)
    password = quote_plus(pg_conn.password)
    host = pg_conn.host
    port = pg_conn.port or 5432
    database = pg_conn.schema

    engine = create_engine(
        f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{database}"
    )

    return engine


def log_audit(dag_id, task_id, run_id, started_at, status, rows=None, error_message=None):
    try:
        engine = get_postgres_engine()
        with engine.begin() as conn:
            conn.execute(text("""
                INSERT INTO sap.load_audit
                    (dag_id, task_id, run_id, started_at, finished_at, status, rows_affected, error_message)
                VALUES
                    (:dag_id, :task_id, :run_id, :started_at, now(), :status, :rows, :error_message)
            """), {
                "dag_id": dag_id,
                "task_id": task_id,
                "run_id": run_id,
                "started_at": started_at,
                "status": status,
                "rows": rows,
                "error_message": error_message,
            })
    except Exception as audit_err:
        print(f"WARNING: failed to write load_audit row: {audit_err}")


def audited(dag_id, task_id):
    def decorator(func):
        def wrapper(**context):
            run_id = context.get("run_id")
            started_at = datetime.utcnow()
            try:
                rows = func()
                log_audit(dag_id, task_id, run_id, started_at, "success", rows=rows)
                return rows
            except Exception as e:
                log_audit(dag_id, task_id, run_id, started_at, "failed", error_message=str(e)[:2000])
                raise
        return wrapper
    return decorator


@audited("item_group_master_load", "extract_hana_to_item_group_staging")
def extract_hana_to_item_group_staging():
    print("Starting Item Group extraction from SAP HANA...")

    hana_conn = BaseHook.get_connection(HANA_CONN_ID)

    hana = dbapi.connect(
        address=hana_conn.host,
        port=int(hana_conn.port),
        user=hana_conn.login,
        password=hana_conn.password
    )

    df = pd.read_sql(ITEM_GROUP_QUERY, hana)

    hana.close()

    print(f"Rows extracted from HANA: {len(df)}")
    print(f"Columns extracted: {list(df.columns)}")

    if df.empty:
        raise ValueError("No item group records found from SAP HANA query.")

    engine = get_postgres_engine()

    with engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE sap.item_group_staging;"))

    df = df.astype(str)
    df = df.replace({"None": None, "nan": None, "NaT": None})

    df.to_sql(
        name="item_group_staging",
        con=engine,
        schema="sap",
        if_exists="append",
        index=False,
        chunksize=5000,
        method="multi"
    )

    print("Item Group staging load completed successfully.")

    return len(df)


@audited("item_group_master_load", "transform_item_group_staging_to_final")
def transform_item_group_staging_to_final():
    print("Starting Item Group transformation into final table...")

    engine = get_postgres_engine()

    with engine.begin() as conn:
        result = conn.execute(text(TRANSFORM_ITEM_GROUP_SQL))

    print("Item Group final table load completed successfully.")

    return result.rowcount


with DAG(
    dag_id="item_group_master_load",
    description="Load Item Group master data from SAP HANA into PostgreSQL staging and final table",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["sap", "hana", "postgres", "item_group"],
) as dag:

    extract_to_staging = PythonOperator(
        task_id="extract_hana_to_item_group_staging",
        python_callable=extract_hana_to_item_group_staging,
    )

    transform_to_final = PythonOperator(
        task_id="transform_item_group_staging_to_final",
        python_callable=transform_item_group_staging_to_final,
    )

    extract_to_staging >> transform_to_final
