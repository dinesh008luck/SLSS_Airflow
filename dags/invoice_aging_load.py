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
#   airflow variables set invoice_aging_rolling_days 90
DEFAULT_ROLLING_WINDOW_DAYS = 90


# NOTE: converted from the SAP Query Manager Invoice Aging / Collection report.
# - Removed the [%0]/[%1] Query Manager popup-parameter syntax.
# - This report computes fields (Bill Status, Payment Days Taken, Current
#   Overdue Days, etc.) against CURRENT_DATE, so the SAME invoice's values
#   change daily even if nothing else about it changed. A plain rolling
#   window on DocDate would stop re-aging any invoice older than the window
#   that's still unpaid. So the filter below pulls invoices with DocDate in
#   the rolling window OR still unpaid (PaidToDate < DocTotal) regardless of
#   age, guaranteeing every open invoice keeps getting refreshed daily
#   without doing a full-table reload every run.
# - Every base table is qualified with the "SLSS_LIVE" schema.
# - Added T0."DocEntry" (not in the original SELECT) as the upsert key —
#   it's already used internally by the Q/P subquery joins and is unique
#   per invoice.
INVOICE_AGING_QUERY_TEMPLATE = """
SELECT
    T0."DocEntry"   AS "DocEntry",
    T1."BPLName"    AS "Branch",
    COALESCE(
      T3."ExtEmpNo" || '-' || T2."SlpName",
      T2."SlpName"
    )               AS "Sales Person",
    'Item Invoice'  AS "Invoice Type",
    T0."CardCode"   AS "Customer Code",
    T0."CardName"   AS "Customer Name",
    INITCAP(TO_VARCHAR(T0."DocDate", 'MON')) AS "Invoice Month",
    T0."DocDate"    AS "Invoice Date",
    IFNULL(N."BeginStr", '') || T0."DocNum" AS "Invoice No.",
    T0."DocNum"     AS "SAP Doc No",
    IFNULL(Q."InvoiceQty", 0)   AS "Invoice Qty",
    T0."DocTotal"   AS "Invoice Amount",
    (T0."DocTotal" - T0."PaidToDate") AS "Current Pending Due",
    T0."DocDueDate" AS "Actual Due Date",
    CASE
      WHEN T0."PaidToDate" >= T0."DocTotal" THEN 'Cleared'
      WHEN T0."PaidToDate" = 0              THEN 'Uncleared'
      ELSE                                 'Partly Cleared'
    END AS "Bill Status",
    CASE
      WHEN T0."PaidToDate" >= T0."DocTotal"
      THEN COALESCE(P."LastPaymentDate", T0."DocDueDate")
      WHEN T0."PaidToDate" < T0."DocTotal" AND P."LastPaymentDate" IS NOT NULL
      THEN P."LastPaymentDate"
      ELSE T0."DocDueDate"
    END AS "Actual Payment Date",
    CASE
      WHEN T0."PaidToDate" >= T0."DocTotal"
      THEN DAYS_BETWEEN(
             T0."DocDate",
             COALESCE(P."LastPaymentDate", T0."DocDueDate")
           )
      WHEN T0."PaidToDate" < T0."DocTotal" AND P."LastPaymentDate" IS NOT NULL
      THEN DAYS_BETWEEN(T0."DocDate", P."LastPaymentDate")
      ELSE 0
    END AS "Payment Days Taken",
    CASE
      WHEN T0."PaidToDate" < T0."DocTotal"
           AND T0."DocDueDate" < CURRENT_DATE
      THEN DAYS_BETWEEN(T0."DocDueDate", CURRENT_DATE)
      ELSE 0
    END AS "Current Overdue Days",
    CASE
      WHEN T0."PaidToDate" >= T0."DocTotal"
           AND DAYS_BETWEEN(T0."DocDate", P."LastPaymentDate") <= 45
      THEN T0."DocTotal"
      WHEN T0."PaidToDate" < T0."DocTotal"
           AND DAYS_BETWEEN(T0."DocDueDate", CURRENT_DATE) <= 45
      THEN (T0."DocTotal" - T0."PaidToDate")
      ELSE 0
    END AS "Paid/OS Less Than 45 Days",
    CASE
      WHEN T0."PaidToDate" >= T0."DocTotal"
           AND DAYS_BETWEEN(T0."DocDate", P."LastPaymentDate") > 45
      THEN T0."DocTotal"
      WHEN T0."PaidToDate" < T0."DocTotal"
           AND DAYS_BETWEEN(T0."DocDueDate", CURRENT_DATE) > 45
      THEN (T0."DocTotal" - T0."PaidToDate")
      ELSE 0
    END AS "Paid/OS More Than 45 Days"
FROM "SLSS_LIVE"."OINV" T0
  JOIN "SLSS_LIVE"."OBPL" T1 ON T0."BPLId" = T1."BPLId"
  LEFT JOIN "SLSS_LIVE"."OSLP" T2 ON T0."SlpCode" = T2."SlpCode"
  LEFT JOIN "SLSS_LIVE"."OHEM" T3 ON T3."salesPrson" = T2."SlpCode"
  LEFT JOIN "SLSS_LIVE"."OCRD" C  ON C."CardCode" = T0."CardCode"
  LEFT JOIN "SLSS_LIVE"."OCTG" G  ON G."GroupNum" = T0."GroupNum"
  LEFT JOIN "SLSS_LIVE"."NNM1" N
    ON N."Series" = T0."Series"
   AND N."ObjectCode" = T0."ObjType"
  LEFT JOIN (
    SELECT "DocEntry", SUM("Quantity") AS "InvoiceQty"
    FROM "SLSS_LIVE"."INV1"
    WHERE "unitMsr" = 'MTS'
    GROUP BY "DocEntry"
  ) Q ON Q."DocEntry" = T0."DocEntry"
  LEFT JOIN (
    SELECT
      LINK."DocEntry",
      SUM(LINK."SumApplied")   AS "PaidAmt",
      MAX(RCT."DocDate")       AS "LastPaymentDate",
      COUNT(*)                   AS "PaymentCount"
    FROM "SLSS_LIVE"."ORCT" RCT
    JOIN "SLSS_LIVE"."RCT2" LINK
      ON LINK."DocNum" = RCT."DocEntry"
    WHERE RCT."Canceled" = 'N'
      AND LINK."SumApplied" > 0
    GROUP BY LINK."DocEntry"
  ) P ON P."DocEntry" = T0."DocEntry"
WHERE
    (
      T0."DocDate" BETWEEN TO_DATE('{from_date}', 'YYYY-MM-DD')
                        AND TO_DATE('{to_date}', 'YYYY-MM-DD')
      OR T0."PaidToDate" < T0."DocTotal"
    )
    AND T0."CardCode" NOT LIKE '%IB%'
    AND Q."InvoiceQty" > 0
    AND EXISTS (
      SELECT 1
      FROM "SLSS_LIVE"."INV1" L
      WHERE L."DocEntry" = T0."DocEntry"
        AND L."ItemCode" IS NOT NULL
    )
"""


TRANSFORM_INVOICE_AGING_SQL = """
INSERT INTO sap.invoice_aging_data (
    doc_entry,
    branch,
    sales_person,
    invoice_type,
    customer_code,
    customer_name,
    invoice_month,
    invoice_date,
    invoice_no,
    sap_doc_no,
    invoice_qty,
    invoice_amount,
    current_pending_due,
    actual_due_date,
    bill_status,
    actual_payment_date,
    payment_days_taken,
    current_overdue_days,
    paid_os_lt_45_days,
    paid_os_gt_45_days
)
SELECT
    NULLIF(TRIM("DocEntry"), '')::INTEGER,
    "Branch",
    "Sales Person",
    "Invoice Type",
    NULLIF(TRIM("Customer Code"), ''),
    "Customer Name",
    "Invoice Month",

    CASE
        WHEN "Invoice Date" IS NULL OR TRIM("Invoice Date") = '' THEN NULL
        WHEN POSITION('/' IN "Invoice Date") > 0 THEN TO_DATE("Invoice Date", 'DD/MM/YY')
        ELSE TO_DATE("Invoice Date", 'YYYY-MM-DD')
    END,

    "Invoice No.",
    NULLIF(TRIM("SAP Doc No"), '')::INTEGER,
    NULLIF(REGEXP_REPLACE(COALESCE("Invoice Qty", ''), '[^0-9.-]', '', 'g'), '')::NUMERIC,
    NULLIF(REGEXP_REPLACE(COALESCE("Invoice Amount", ''), '[^0-9.-]', '', 'g'), '')::NUMERIC,
    NULLIF(REGEXP_REPLACE(COALESCE("Current Pending Due", ''), '[^0-9.-]', '', 'g'), '')::NUMERIC,

    CASE
        WHEN "Actual Due Date" IS NULL OR TRIM("Actual Due Date") = '' THEN NULL
        WHEN POSITION('/' IN "Actual Due Date") > 0 THEN TO_DATE("Actual Due Date", 'DD/MM/YY')
        ELSE TO_DATE("Actual Due Date", 'YYYY-MM-DD')
    END,

    "Bill Status",

    CASE
        WHEN "Actual Payment Date" IS NULL OR TRIM("Actual Payment Date") = '' THEN NULL
        WHEN POSITION('/' IN "Actual Payment Date") > 0 THEN TO_DATE("Actual Payment Date", 'DD/MM/YY')
        ELSE TO_DATE("Actual Payment Date", 'YYYY-MM-DD')
    END,

    NULLIF(REGEXP_REPLACE(COALESCE("Payment Days Taken", ''), '[^0-9-]', '', 'g'), '')::INTEGER,
    NULLIF(REGEXP_REPLACE(COALESCE("Current Overdue Days", ''), '[^0-9-]', '', 'g'), '')::INTEGER,
    NULLIF(REGEXP_REPLACE(COALESCE("Paid/OS Less Than 45 Days", ''), '[^0-9.-]', '', 'g'), '')::NUMERIC,
    NULLIF(REGEXP_REPLACE(COALESCE("Paid/OS More Than 45 Days", ''), '[^0-9.-]', '', 'g'), '')::NUMERIC

FROM sap.invoice_aging_staging

ON CONFLICT (doc_entry) DO UPDATE SET
    row_updated_at          = now(),
    branch                 = EXCLUDED.branch,
    sales_person            = EXCLUDED.sales_person,
    invoice_type            = EXCLUDED.invoice_type,
    customer_code           = EXCLUDED.customer_code,
    customer_name           = EXCLUDED.customer_name,
    invoice_month           = EXCLUDED.invoice_month,
    invoice_date            = EXCLUDED.invoice_date,
    invoice_no              = EXCLUDED.invoice_no,
    sap_doc_no               = EXCLUDED.sap_doc_no,
    invoice_qty             = EXCLUDED.invoice_qty,
    invoice_amount          = EXCLUDED.invoice_amount,
    current_pending_due     = EXCLUDED.current_pending_due,
    actual_due_date         = EXCLUDED.actual_due_date,
    bill_status              = EXCLUDED.bill_status,
    actual_payment_date     = EXCLUDED.actual_payment_date,
    payment_days_taken      = EXCLUDED.payment_days_taken,
    current_overdue_days    = EXCLUDED.current_overdue_days,
    paid_os_lt_45_days      = EXCLUDED.paid_os_lt_45_days,
    paid_os_gt_45_days      = EXCLUDED.paid_os_gt_45_days;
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
        rolling_days = int(Variable.get("invoice_aging_rolling_days", default_var=DEFAULT_ROLLING_WINDOW_DAYS))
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


@audited("invoice_aging_load", "extract_hana_to_invoice_aging_staging")
def extract_hana_to_invoice_aging_staging():
    from_date, to_date = get_date_window()
    print(f"Starting Invoice Aging extraction from SAP HANA (DocDate window {from_date} to {to_date}, plus any still-unpaid invoice regardless of age)...")

    hana_conn = BaseHook.get_connection(HANA_CONN_ID)

    hana = dbapi.connect(
        address=hana_conn.host,
        port=int(hana_conn.port),
        user=hana_conn.login,
        password=hana_conn.password
    )

    query = INVOICE_AGING_QUERY_TEMPLATE.format(from_date=from_date, to_date=to_date)
    df = pd.read_sql(query, hana)

    hana.close()

    print(f"Rows extracted from HANA: {len(df)}")
    print(f"Columns extracted: {list(df.columns)}")

    if df.empty:
        print("No invoice aging records found for this window. Skipping staging load.")
        return 0

    engine = get_postgres_engine()

    with engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE sap.invoice_aging_staging;"))

    df = df.astype(str)
    df = df.replace({"None": None, "nan": None, "NaT": None})

    df.to_sql(
        name="invoice_aging_staging",
        con=engine,
        schema="sap",
        if_exists="append",
        index=False,
        chunksize=5000,
        method="multi"
    )

    print("Invoice Aging staging load completed successfully.")

    return len(df)


@audited("invoice_aging_load", "transform_invoice_aging_staging_to_final")
def transform_invoice_aging_staging_to_final():
    print("Starting Invoice Aging upsert into final table...")

    engine = get_postgres_engine()

    with engine.begin() as conn:
        result = conn.execute(text("SELECT COUNT(*) FROM sap.invoice_aging_staging;"))
        staging_count = result.scalar()

        if not staging_count:
            print("Staging table is empty. Nothing to upsert.")
            return 0

        upsert_result = conn.execute(text(TRANSFORM_INVOICE_AGING_SQL))

    print("Invoice Aging final table upsert completed successfully.")

    return upsert_result.rowcount


with DAG(
    dag_id="invoice_aging_load",
    description="Load Invoice Aging / Collection data from SAP HANA Query Manager SQL into PostgreSQL staging and final table (90-day rolling window + always-refresh unpaid invoices, upsert)",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["sap", "hana", "postgres", "invoice_aging"],
) as dag:

    extract_to_staging = PythonOperator(
        task_id="extract_hana_to_invoice_aging_staging",
        python_callable=extract_hana_to_invoice_aging_staging,
    )

    transform_to_final = PythonOperator(
        task_id="transform_invoice_aging_staging_to_final",
        python_callable=transform_invoice_aging_staging_to_final,
    )

    extract_to_staging >> transform_to_final
