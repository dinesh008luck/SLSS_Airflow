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


# NOTE: schema qualifier standardized to quoted "SLSS_LIVE" to match the
# other DAGs (the original query used unquoted lowercase slss_live).
SALES_EMPLOYEE_HIERARCHY_QUERY = """
SELECT
    EMP."ExtEmpNo" AS "EMP ID",
    SLP."SlpName" AS "Salesperson Name",
    EMP."ExtEmpNo" || '-' || SLP."SlpName" AS "Salesperson",
    EMP."firstName" || ' ' || EMP."lastName" AS "Employee Name",
    MGR."ExtEmpNo" AS "Manager ID",
    MGR."firstName" || ' ' || MGR."lastName" AS "Manager Name",
    MGR."ExtEmpNo" || '-' || MGR."firstName" || ' ' || MGR."lastName" AS "Manager Salesperson",
    IFNULL(TEAM."name", 'No Team Assigned') AS "Team Name",
    IFNULL(TMEM."role", 'No Role') AS "Role in Team"
FROM "SLSS_LIVE"."OHEM" EMP
LEFT JOIN "SLSS_LIVE"."OHEM" MGR
       ON EMP."manager" = MGR."empID"
INNER JOIN "SLSS_LIVE"."OSLP" SLP
       ON EMP."salesPrson" = SLP."SlpCode"
LEFT JOIN "SLSS_LIVE"."HTM1" TMEM
       ON EMP."empID" = TMEM."empID"
LEFT JOIN "SLSS_LIVE"."OHTM" TEAM
       ON TEAM."teamID" = TMEM."teamID"
WHERE SLP."Active" = 'Y'
"""


TRANSFORM_SALES_EMPLOYEE_HIERARCHY_SQL = """
TRUNCATE TABLE sap.sales_employee_hierarchy;

INSERT INTO sap.sales_employee_hierarchy (
    emp_id,
    salesperson_name,
    salesperson,
    employee_name,
    manager_id,
    manager_name,
    manager_salesperson,
    team_name,
    role_in_team
)
SELECT
    "EMP ID",
    "Salesperson Name",
    "Salesperson",
    "Employee Name",
    "Manager ID",
    "Manager Name",
    "Manager Salesperson",
    "Team Name",
    "Role in Team"
FROM sap.sales_employee_hierarchy_staging;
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


@audited("sales_employee_hierarchy_load", "extract_hana_to_sales_employee_hierarchy_staging")
def extract_hana_to_sales_employee_hierarchy_staging():
    print("Starting Sales Employee Hierarchy extraction from SAP HANA...")

    hana_conn = BaseHook.get_connection(HANA_CONN_ID)

    hana = dbapi.connect(
        address=hana_conn.host,
        port=int(hana_conn.port),
        user=hana_conn.login,
        password=hana_conn.password
    )

    df = pd.read_sql(SALES_EMPLOYEE_HIERARCHY_QUERY, hana)

    hana.close()

    print(f"Rows extracted from HANA: {len(df)}")
    print(f"Columns extracted: {list(df.columns)}")

    if df.empty:
        raise ValueError("No sales employee hierarchy records found from SAP HANA query.")

    engine = get_postgres_engine()

    with engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE sap.sales_employee_hierarchy_staging;"))

    df = df.astype(str)
    df = df.replace({"None": None, "nan": None, "NaT": None})

    df.to_sql(
        name="sales_employee_hierarchy_staging",
        con=engine,
        schema="sap",
        if_exists="append",
        index=False,
        chunksize=5000,
        method="multi"
    )

    print("Sales Employee Hierarchy staging load completed successfully.")

    return len(df)


@audited("sales_employee_hierarchy_load", "transform_sales_employee_hierarchy_staging_to_final")
def transform_sales_employee_hierarchy_staging_to_final():
    print("Starting Sales Employee Hierarchy transformation into final table...")

    engine = get_postgres_engine()

    with engine.begin() as conn:
        result = conn.execute(text(TRANSFORM_SALES_EMPLOYEE_HIERARCHY_SQL))

    print("Sales Employee Hierarchy final table load completed successfully.")

    return result.rowcount


with DAG(
    dag_id="sales_employee_hierarchy_load",
    description="Load Sales Employee hierarchy and team data from SAP HANA into PostgreSQL staging and final table",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["sap", "hana", "postgres", "sales_employee_hierarchy"],
) as dag:

    extract_to_staging = PythonOperator(
        task_id="extract_hana_to_sales_employee_hierarchy_staging",
        python_callable=extract_hana_to_sales_employee_hierarchy_staging,
    )

    transform_to_final = PythonOperator(
        task_id="transform_sales_employee_hierarchy_staging_to_final",
        python_callable=transform_sales_employee_hierarchy_staging_to_final,
    )

    extract_to_staging >> transform_to_final
