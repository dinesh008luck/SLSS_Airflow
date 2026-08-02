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

STAGING_TABLE = "bp_target_staging"
HISTORY_TABLE = "bp_target_history"

# The "@" prefix means this is a SAP B1 user-defined table, so its column
# list is not fixed the way OINV/ORCT etc. are — someone can add a new
# U_ field to this UDT in SAP at any time. This DAG is schema-adaptive:
# staging is fully replaced every run to match whatever columns HANA
# returns, and history auto-adds any new column it hasn't seen before
# rather than failing.
#
# NOTE: originally this filtered on T0."Code" LIKE '30-%', but that prefix
# increments by 1 every month (30-, 31-, 32-, ...) and would need manual
# updating forever. Instead this resolves the CURRENT active period's Code
# dynamically via OFPR (period definitions with real date ranges) and
# @ESPL_MD_BPTARGET (the header table linking a period's AbsEntry to its
# Code) — the same linkage already used elsewhere in customer_master_load.py.
# This is authoritative from SAP itself and needs no maintenance as months
# pass, regardless of how the Code prefix is numbered internally.
BP_TARGET_QUERY = """
SELECT T2.*
FROM "SLSS_LIVE"."OFPR" A
INNER JOIN "SLSS_LIVE"."@ESPL_MD_BPTARGET" T1
    ON A."AbsEntry" = T1."U_PERIODABS"
INNER JOIN "SLSS_LIVE"."@ESPL_MR_BPTARGET" T2
    ON T1."Code" = T2."Code"
WHERE CURRENT_DATE BETWEEN A."F_RefDate" AND A."T_RefDate"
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


@audited("bp_target_load", "extract_hana_to_bp_target_staging")
def extract_hana_to_bp_target_staging():
    print("Starting BP Target extraction from SAP HANA...")

    hana_conn = BaseHook.get_connection(HANA_CONN_ID)

    hana = dbapi.connect(
        address=hana_conn.host,
        port=int(hana_conn.port),
        user=hana_conn.login,
        password=hana_conn.password
    )

    df = pd.read_sql(BP_TARGET_QUERY, hana)

    hana.close()

    print(f"Rows extracted from HANA: {len(df)}")
    print(f"Columns extracted: {list(df.columns)}")

    if df.empty:
        raise ValueError("No BP Target records found from SAP HANA query (Code LIKE '30-%').")

    df = df.astype(str)
    df = df.replace({"None": None, "nan": None, "NaT": None})

    engine = get_postgres_engine()

    # Staging always mirrors today's full pull exactly. Using if_exists="replace"
    # (rather than TRUNCATE + fixed-column INSERT) means it self-adapts if SAP
    # adds/removes a column on the UDT, with no DDL maintenance needed here.
    df.to_sql(
        name=STAGING_TABLE,
        con=engine,
        schema="sap",
        if_exists="replace",
        index=False,
        chunksize=5000,
        method="multi"
    )

    print("BP Target staging load completed successfully.")

    return len(df)


@audited("bp_target_load", "append_bp_target_staging_to_history")
def append_bp_target_staging_to_history():
    print("Starting BP Target append into history table...")

    engine = get_postgres_engine()

    with engine.begin() as conn:
        staging_cols = [
            row[0] for row in conn.execute(text("""
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = 'sap' AND table_name = :t
                ORDER BY ordinal_position
            """), {"t": STAGING_TABLE})
        ]

        if not staging_cols:
            print("Staging table has no columns / does not exist. Nothing to append.")
            return 0

        history_exists = conn.execute(text("""
            SELECT EXISTS (
                SELECT 1 FROM information_schema.tables
                WHERE table_schema = 'sap' AND table_name = :t
            )
        """), {"t": HISTORY_TABLE}).scalar()

        if not history_exists:
            col_defs = ", ".join(f'"{c}" TEXT' for c in staging_cols)
            conn.execute(text(f"""
                CREATE TABLE sap.{HISTORY_TABLE} (
                    snapshot_date DATE NOT NULL DEFAULT CURRENT_DATE,
                    loaded_at TIMESTAMP NOT NULL DEFAULT now(),
                    {col_defs}
                )
            """))
            print(f"Created sap.{HISTORY_TABLE} with columns: {staging_cols}")
        else:
            existing_cols = {
                row[0] for row in conn.execute(text("""
                    SELECT column_name
                    FROM information_schema.columns
                    WHERE table_schema = 'sap' AND table_name = :t
                """), {"t": HISTORY_TABLE})
            }
            for col in staging_cols:
                if col not in existing_cols:
                    conn.execute(text(f'ALTER TABLE sap.{HISTORY_TABLE} ADD COLUMN "{col}" TEXT'))
                    print(f"Added new column '{col}' to sap.{HISTORY_TABLE} (new SAP UDT field).")

        col_list = ", ".join(f'"{c}"' for c in staging_cols)

        # Append-only: one full snapshot per day, keyed by snapshot_date.
        # No dedupe/upsert here on purpose — the repeated rows across days
        # ARE the history being asked for.
        insert_result = conn.execute(text(f"""
            INSERT INTO sap.{HISTORY_TABLE} (snapshot_date, {col_list})
            SELECT CURRENT_DATE, {col_list}
            FROM sap.{STAGING_TABLE}
        """))

    print("BP Target history append completed successfully.")

    return insert_result.rowcount


with DAG(
    dag_id="bp_target_load",
    description="Load BP Target (@ESPL_MR_BPTARGET) data from SAP HANA into a daily-refreshed Postgres staging table and an append-only history table",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["sap", "hana", "postgres", "bp_target"],
) as dag:

    extract_to_staging = PythonOperator(
        task_id="extract_hana_to_bp_target_staging",
        python_callable=extract_hana_to_bp_target_staging,
    )

    append_to_history = PythonOperator(
        task_id="append_bp_target_staging_to_history",
        python_callable=append_bp_target_staging_to_history,
    )

    extract_to_staging >> append_to_history
