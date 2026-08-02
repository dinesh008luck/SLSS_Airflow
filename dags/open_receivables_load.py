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


# NOTE: this report is already scoped to DocStatus = 'O' and Balance Due > 0,
# i.e. it always returns exactly the currently-outstanding invoices. That
# means truncate + full reload every run is correct here (unlike the
# invoice_aging DAG) — an invoice that gets paid simply stops matching the
# filter and drops out of next hour's pull on its own, no delete/upsert
# logic needed.
# Added OINV."DocEntry" (not in the original SELECT) purely as a stable
# reference key, since DocNum alone isn't guaranteed globally unique.
OPEN_RECEIVABLES_QUERY = """
SELECT
    OINV."DocEntry" AS "DocEntry",
    OBPL."BPLName" AS "Branch",
    OINV."DocNum" AS "Doc. No.",
    OINV."TaxDate" AS "Document Date",
    OCRD."CardCode" AS "BP Code",
    OCRD."CardName" AS "BP Name",
    OHEM2."ExtEmpNo" AS "Salesman Emp Code",
    OSLP2."SlpName" AS "Salesman",
    OINV."DocDueDate" AS "Due Date",
    DAYS_BETWEEN(OINV."TaxDate", CURRENT_DATE) AS "Pending Days",
    OINV."DocTotal" AS "Original Amount",
    (OINV."DocTotal"
     - OINV."PaidToDate"
     - IFNULL(CM."CreditApplied",0)
    ) AS "Balance Due"

FROM "SLSS_LIVE"."OINV" OINV
LEFT JOIN "SLSS_LIVE"."OCRD" OCRD
    ON OCRD."CardCode" = OINV."CardCode"
LEFT JOIN "SLSS_LIVE"."OBPL" OBPL
    ON OBPL."BPLId" = OINV."BPLId"
LEFT JOIN "SLSS_LIVE"."OSLP" OSLP2
    ON OSLP2."SlpCode" = OCRD."SlpCode"
LEFT JOIN "SLSS_LIVE"."OHEM" OHEM2
    ON OHEM2."salesPrson" = OSLP2."SlpCode"
LEFT JOIN (
    SELECT
        RIN1."BaseEntry",
        SUM(RIN1."LineTotal") AS "CreditApplied"
    FROM "SLSS_LIVE"."ORIN" ORIN
    INNER JOIN "SLSS_LIVE"."RIN1" RIN1
        ON ORIN."DocEntry" = RIN1."DocEntry"
    WHERE ORIN."DocStatus" = 'C'
      AND ORIN."CANCELED" = 'N'
      AND RIN1."BaseType" = 13
    GROUP BY RIN1."BaseEntry"
) CM
    ON CM."BaseEntry" = OINV."DocEntry"
WHERE
    LEFT(OCRD."CardCode",2) <> 'IB'
    AND OINV."DocStatus" = 'O'
    AND OINV."CANCELED" = 'N'
    AND OINV."DocSubType" <> 'DN'
    AND (OINV."DocTotal"
         - OINV."PaidToDate"
         - IFNULL(CM."CreditApplied",0)
        ) > 0
ORDER BY
    OINV."TaxDate",
    OINV."DocNum"
"""


TRANSFORM_OPEN_RECEIVABLES_SQL = """
TRUNCATE TABLE sap.open_receivables;

INSERT INTO sap.open_receivables (
    doc_entry,
    branch,
    doc_no,
    document_date,
    bp_code,
    bp_name,
    salesman_emp_code,
    salesman,
    due_date,
    pending_days,
    original_amount,
    balance_due
)
SELECT
    NULLIF(TRIM("DocEntry"), '')::INTEGER,
    "Branch",
    NULLIF(TRIM("Doc. No."), '')::INTEGER,

    CASE
        WHEN "Document Date" IS NULL OR TRIM("Document Date") = '' THEN NULL
        WHEN POSITION('/' IN "Document Date") > 0 THEN TO_DATE("Document Date", 'DD/MM/YY')
        ELSE TO_DATE("Document Date", 'YYYY-MM-DD')
    END,

    "BP Code",
    "BP Name",
    "Salesman Emp Code",
    "Salesman",

    CASE
        WHEN "Due Date" IS NULL OR TRIM("Due Date") = '' THEN NULL
        WHEN POSITION('/' IN "Due Date") > 0 THEN TO_DATE("Due Date", 'DD/MM/YY')
        ELSE TO_DATE("Due Date", 'YYYY-MM-DD')
    END,

    NULLIF(REGEXP_REPLACE(COALESCE("Pending Days", ''), '[^0-9-]', '', 'g'), '')::INTEGER,
    NULLIF(REGEXP_REPLACE(COALESCE("Original Amount", ''), '[^0-9.-]', '', 'g'), '')::NUMERIC,
    NULLIF(REGEXP_REPLACE(COALESCE("Balance Due", ''), '[^0-9.-]', '', 'g'), '')::NUMERIC

FROM sap.open_receivables_staging;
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


@audited("open_receivables_load", "extract_hana_to_open_receivables_staging")
def extract_hana_to_open_receivables_staging():
    print("Starting Open Receivables extraction from SAP HANA...")

    hana_conn = BaseHook.get_connection(HANA_CONN_ID)

    hana = dbapi.connect(
        address=hana_conn.host,
        port=int(hana_conn.port),
        user=hana_conn.login,
        password=hana_conn.password
    )

    df = pd.read_sql(OPEN_RECEIVABLES_QUERY, hana)

    hana.close()

    print(f"Rows extracted from HANA: {len(df)}")
    print(f"Columns extracted: {list(df.columns)}")

    engine = get_postgres_engine()

    with engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE sap.open_receivables_staging;"))

    if df.empty:
        print("No open receivables found (everything is currently settled). Staging left empty.")
        return 0

    df = df.astype(str)
    df = df.replace({"None": None, "nan": None, "NaT": None})

    df.to_sql(
        name="open_receivables_staging",
        con=engine,
        schema="sap",
        if_exists="append",
        index=False,
        chunksize=5000,
        method="multi"
    )

    print("Open Receivables staging load completed successfully.")

    return len(df)


@audited("open_receivables_load", "transform_open_receivables_staging_to_final")
def transform_open_receivables_staging_to_final():
    print("Starting Open Receivables transformation into final table...")

    engine = get_postgres_engine()

    with engine.begin() as conn:
        # TRUNCATE + INSERT runs even when staging is empty on purpose:
        # if every outstanding invoice got paid since the last run, the
        # final table SHOULD end up empty too, not keep stale rows.
        result = conn.execute(text(TRANSFORM_OPEN_RECEIVABLES_SQL))

    print("Open Receivables final table load completed successfully.")

    return result.rowcount


with DAG(
    dag_id="open_receivables_load",
    description="Load open/outstanding AR invoices from SAP HANA into PostgreSQL staging and final table, refreshed hourly",
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    tags=["sap", "hana", "postgres", "open_receivables"],
) as dag:

    extract_to_staging = PythonOperator(
        task_id="extract_hana_to_open_receivables_staging",
        python_callable=extract_hana_to_open_receivables_staging,
    )

    transform_to_final = PythonOperator(
        task_id="transform_open_receivables_staging_to_final",
        python_callable=transform_open_receivables_staging_to_final,
    )

    extract_to_staging >> transform_to_final
