from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook
from airflow.models import Variable

from datetime import datetime, timedelta
from hdbcli import dbapi
from sqlalchemy import create_engine, text
from urllib.parse import quote_plus
import pandas as pd


HANA_CONN_ID = "sap_hana"
POSTGRES_CONN_ID = "postgres_slss"

# Override without touching code via:
#   airflow variables set incoming_payment_rolling_days 3
DEFAULT_ROLLING_WINDOW_DAYS = 3


# NOTE: converted from the SAP Query Manager "Incoming Payment Register with
# Filters" report.
# - Removed the DECLARE/`[%0..%3]` Query Manager parameter syntax. The
#   optional Branch/BPName filters existed for an interactive report UI and
#   are dropped here — a scheduled batch load pulls every branch/customer
#   for the date window. FromDate/ToDate are computed in Python and
#   substituted as literal DATE strings (safe: internally computed, not
#   user-supplied input).
# - Every base table is qualified with the "SLSS_LIVE" schema.
# - Added T0."DocEntry" (not in the original SELECT) as the upsert key,
#   since DocNum alone isn't guaranteed globally unique the way DocEntry is.
INCOMING_PAYMENT_QUERY_TEMPLATE = """
SELECT
  T0."DocEntry"             AS "DocEntry",
  OBPL."BPLName"            AS "Branch Name",
  T0."CreateDate"           AS "Entry Created Date",
  UUSR."USER_CODE"          AS "Created By User",
  T0."DocNum"               AS "Incoming Payment No",
  T0."DocDate"              AS "Posting Date",
  T0."TaxDate"              AS "Document Date",
  T0."CardCode"             AS "Customer Code",
  T0."CardName"             AS "Customer Name",
  T2."SlpName"              AS "Sales Person",
  T0."DocTotal"             AS "Amount Received",
  CASE
    WHEN T0."CashSum"  > 0 THEN 'Cash'
    WHEN T0."TrsfrSum" > 0 THEN 'Bank Transfer'
    WHEN EXISTS (
      SELECT 1
      FROM "SLSS_LIVE"."RCT2"
      WHERE "RCT2"."DocNum" = T0."DocNum"
    ) THEN 'Cheque'
    ELSE 'Other'
  END                      AS "Mode of Payment",
  T0."TrsfrAcct"           AS "Bank GL Code",
  T4."AcctName"            AS "Bank GL Name",
  T0."TrsfrDate"           AS "Transfer Date",
  T0."TrsfrRef"            AS "Bank Reference No",
  T0."Comments"            AS "Remarks",
  T0."TrsfrRef"            AS "Transfer Reference Details"
FROM "SLSS_LIVE"."ORCT" T0
LEFT JOIN "SLSS_LIVE"."OBPL" OBPL ON T0."BPLId"     = OBPL."BPLId"
LEFT JOIN "SLSS_LIVE"."OUSR" UUSR ON T0."UserSign"  = UUSR."USERID"
LEFT JOIN "SLSS_LIVE"."OACT" T4   ON T0."TrsfrAcct" = T4."AcctCode"
LEFT JOIN "SLSS_LIVE"."OCRD" CUST ON T0."CardCode"  = CUST."CardCode"
LEFT JOIN "SLSS_LIVE"."OSLP" T2   ON CUST."SlpCode" = T2."SlpCode"
WHERE
  T0."Canceled" = 'N'
  AND CUST."CardType" = 'C'
  AND T0."TaxDate" BETWEEN TO_DATE('{from_date}', 'YYYY-MM-DD')
                        AND TO_DATE('{to_date}', 'YYYY-MM-DD')
ORDER BY
  OBPL."BPLName",
  T0."DocNum"
"""


TRANSFORM_INCOMING_PAYMENT_SQL = """
INSERT INTO sap.incoming_payment_data (
    doc_entry,
    branch_name,
    entry_created_date,
    created_by_user,
    incoming_payment_no,
    posting_date,
    document_date,
    customer_code,
    customer_name,
    sales_person,
    amount_received,
    mode_of_payment,
    bank_gl_code,
    bank_gl_name,
    transfer_date,
    bank_reference_no,
    remarks,
    transfer_reference_details
)
SELECT
    NULLIF(TRIM("DocEntry"), '')::INTEGER,
    "Branch Name",

    CASE
        WHEN "Entry Created Date" IS NULL OR TRIM("Entry Created Date") = '' THEN NULL
        WHEN POSITION('/' IN "Entry Created Date") > 0 THEN TO_DATE("Entry Created Date", 'DD/MM/YY')
        ELSE TO_DATE("Entry Created Date", 'YYYY-MM-DD')
    END,

    "Created By User",
    NULLIF(TRIM("Incoming Payment No"), '')::INTEGER,

    CASE
        WHEN "Posting Date" IS NULL OR TRIM("Posting Date") = '' THEN NULL
        WHEN POSITION('/' IN "Posting Date") > 0 THEN TO_DATE("Posting Date", 'DD/MM/YY')
        ELSE TO_DATE("Posting Date", 'YYYY-MM-DD')
    END,

    CASE
        WHEN "Document Date" IS NULL OR TRIM("Document Date") = '' THEN NULL
        WHEN POSITION('/' IN "Document Date") > 0 THEN TO_DATE("Document Date", 'DD/MM/YY')
        ELSE TO_DATE("Document Date", 'YYYY-MM-DD')
    END,

    NULLIF(TRIM("Customer Code"), ''),
    "Customer Name",
    "Sales Person",

    NULLIF(REGEXP_REPLACE(COALESCE("Amount Received", ''), '[^0-9.-]', '', 'g'), '')::NUMERIC,

    "Mode of Payment",
    "Bank GL Code",
    "Bank GL Name",

    CASE
        WHEN "Transfer Date" IS NULL OR TRIM("Transfer Date") = '' THEN NULL
        WHEN POSITION('/' IN "Transfer Date") > 0 THEN TO_DATE("Transfer Date", 'DD/MM/YY')
        ELSE TO_DATE("Transfer Date", 'YYYY-MM-DD')
    END,

    "Bank Reference No",
    "Remarks",
    "Transfer Reference Details"

FROM sap.incoming_payment_staging

ON CONFLICT (doc_entry) DO UPDATE SET
    row_updated_at                = now(),
    branch_name                  = EXCLUDED.branch_name,
    entry_created_date           = EXCLUDED.entry_created_date,
    created_by_user              = EXCLUDED.created_by_user,
    incoming_payment_no          = EXCLUDED.incoming_payment_no,
    posting_date                 = EXCLUDED.posting_date,
    document_date                = EXCLUDED.document_date,
    customer_code                = EXCLUDED.customer_code,
    customer_name                = EXCLUDED.customer_name,
    sales_person                 = EXCLUDED.sales_person,
    amount_received              = EXCLUDED.amount_received,
    mode_of_payment              = EXCLUDED.mode_of_payment,
    bank_gl_code                 = EXCLUDED.bank_gl_code,
    bank_gl_name                 = EXCLUDED.bank_gl_name,
    transfer_date                = EXCLUDED.transfer_date,
    bank_reference_no            = EXCLUDED.bank_reference_no,
    remarks                      = EXCLUDED.remarks,
    transfer_reference_details   = EXCLUDED.transfer_reference_details;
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


def get_date_window():
    try:
        rolling_days = int(Variable.get("incoming_payment_rolling_days", default_var=DEFAULT_ROLLING_WINDOW_DAYS))
    except (TypeError, ValueError):
        rolling_days = DEFAULT_ROLLING_WINDOW_DAYS

    today = datetime.now().date()
    from_date = today - timedelta(days=rolling_days)
    to_date = today

    return from_date.strftime("%Y-%m-%d"), to_date.strftime("%Y-%m-%d")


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


@audited("incoming_payment_load", "extract_hana_to_incoming_payment_staging")
def extract_hana_to_incoming_payment_staging():
    from_date, to_date = get_date_window()
    print(f"Starting Incoming Payment extraction from SAP HANA for window {from_date} to {to_date}...")

    hana_conn = BaseHook.get_connection(HANA_CONN_ID)

    hana = dbapi.connect(
        address=hana_conn.host,
        port=int(hana_conn.port),
        user=hana_conn.login,
        password=hana_conn.password
    )

    query = INCOMING_PAYMENT_QUERY_TEMPLATE.format(from_date=from_date, to_date=to_date)
    df = pd.read_sql(query, hana)

    hana.close()

    print(f"Rows extracted from HANA: {len(df)}")
    print(f"Columns extracted: {list(df.columns)}")

    if df.empty:
        print("No incoming payment records found for this window. Skipping staging load.")
        return 0

    engine = get_postgres_engine()

    with engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE sap.incoming_payment_staging;"))

    df = df.astype(str)
    df = df.replace({"None": None, "nan": None, "NaT": None})

    df.to_sql(
        name="incoming_payment_staging",
        con=engine,
        schema="sap",
        if_exists="append",
        index=False,
        chunksize=5000,
        method="multi"
    )

    print("Incoming Payment staging load completed successfully.")

    return len(df)


@audited("incoming_payment_load", "transform_incoming_payment_staging_to_final")
def transform_incoming_payment_staging_to_final():
    print("Starting Incoming Payment upsert into final table...")

    engine = get_postgres_engine()

    with engine.begin() as conn:
        result = conn.execute(text("SELECT COUNT(*) FROM sap.incoming_payment_staging;"))
        staging_count = result.scalar()

        if not staging_count:
            print("Staging table is empty. Nothing to upsert.")
            return 0

        upsert_result = conn.execute(text(TRANSFORM_INCOMING_PAYMENT_SQL))

    print("Incoming Payment final table upsert completed successfully.")

    return upsert_result.rowcount


with DAG(
    dag_id="incoming_payment_load",
    description="Load Incoming Payment (receipt) data from SAP HANA Query Manager SQL into PostgreSQL staging and final table (rolling window upsert)",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["sap", "hana", "postgres", "incoming_payment"],
) as dag:

    extract_to_staging = PythonOperator(
        task_id="extract_hana_to_incoming_payment_staging",
        python_callable=extract_hana_to_incoming_payment_staging,
    )

    transform_to_final = PythonOperator(
        task_id="transform_incoming_payment_staging_to_final",
        python_callable=transform_incoming_payment_staging_to_final,
    )

    extract_to_staging >> transform_to_final
