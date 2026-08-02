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

# How many days back (in addition to today) to re-pull each run, so invoices
# posted late in SAP still get caught. Override without touching code via:
#   airflow variables set sales_invoice_rolling_days 3
DEFAULT_ROLLING_WINDOW_DAYS = 3


# NOTE: converted from the SAP Query Manager script.
# - Removed the DECLARE/`[%2]`/`[%3]` Query Manager parameter syntax; FROMDATE
#   and TODATE are now computed in Python and substituted as literal DATE
#   strings below (safe here since they are internally computed dates, not
#   user-supplied input).
# - Every base table is qualified with the "SLSS_LIVE" schema.
# - Added OINV."DocEntry" and INV1."LineNum" to the SELECT list. These were
#   not in the original report output, but every other column is at the
#   invoice-line grain and there's no natural business key to dedupe/upsert
#   on, so these two together become the unique key downstream.
SALES_INVOICE_QUERY_TEMPLATE = """
WITH Unique_GST AS (
    SELECT "CardCode",
           "GSTRegnNo",
           ROW_NUMBER() OVER (PARTITION BY "CardCode" ORDER BY "AdresType") AS rn
    FROM "SLSS_LIVE"."CRD1"
),
Unique_PAN AS (
    SELECT "CardCode",
           "TaxId0",
           ROW_NUMBER() OVER (PARTITION BY "CardCode" ORDER BY "Address") AS rn
    FROM "SLSS_LIVE"."CRD7"
),
SO_Details AS (
    SELECT
        I1."DocEntry",
        MAX(O."DocNum")  AS "SalesOrderNumber",
        MAX(O."DocDate") AS "SalesOrderDate"
    FROM "SLSS_LIVE"."INV1" I1
    INNER JOIN "SLSS_LIVE"."ORDR" O
        ON I1."BaseType" = 17
       AND I1."BaseEntry" = O."DocEntry"
    GROUP BY I1."DocEntry"
)
SELECT
    OINV."DocEntry" AS "DocEntry",
    INV1."LineNum" AS "LineNum",
    OBPL."BPLName" AS "Branch Name",
    SO."SalesOrderDate" AS "Sales Order Date",
    SO."SalesOrderNumber" AS "Sales Order Number",
    OINV."DocDate" AS "Invoice Date",
    OINV."DocNum" AS "Invoice Number",
    OINV."CardName" AS "Customer Name",
    UG."GSTRegnNo" AS "GSTIN",
    UP."TaxId0" AS "PAN",
    OINV."CardCode" AS "Customer Code",
    INV1."Dscription" AS "Product Name",
    INV1."WhsCode" AS "Warehouse",
    OBPL."U_LOCATION" AS "Branch Location",
    OSLP."SlpName" AS "Salesperson Name",
    OITB."ItmsGrpNam" AS "Item Group",
    INV1."ItemCode" AS "Item Code",
    OITM."SalUnitMsr" AS "Sales UoM",
    INV1."Quantity" AS "Quantity Sold",
    INV1."LineTotal" AS "Total Price (Before Tax)",
    OINV."DocCur" AS "Currency",
    INV1."PriceAfVAT" AS "Unit Price (After Tax)",
    INV1."VatSum" AS "Tax Amount",
    (INV1."LineTotal" + INV1."VatSum") AS "Total Price (After Tax)",
    OINV."DiscPrcnt" AS "Discount %",
    OINV."DocTotal" AS "Invoice Total"
FROM "SLSS_LIVE"."OINV" OINV
INNER JOIN "SLSS_LIVE"."INV1" INV1
    ON OINV."DocEntry" = INV1."DocEntry"
LEFT JOIN SO_Details SO
    ON OINV."DocEntry" = SO."DocEntry"
LEFT JOIN "SLSS_LIVE"."OITM" OITM
    ON INV1."ItemCode" = OITM."ItemCode"
LEFT JOIN "SLSS_LIVE"."OITB" OITB
    ON OITM."ItmsGrpCod" = OITB."ItmsGrpCod"
LEFT JOIN "SLSS_LIVE"."OBPL" OBPL
    ON OINV."BPLId" = OBPL."BPLId"
LEFT JOIN "SLSS_LIVE"."OSLP" OSLP
    ON OINV."SlpCode" = OSLP."SlpCode"
LEFT JOIN Unique_PAN UP
    ON OINV."CardCode" = UP."CardCode"
   AND UP.rn = 1
LEFT JOIN Unique_GST UG
    ON OINV."CardCode" = UG."CardCode"
   AND UG.rn = 1
WHERE OINV."DocDate" BETWEEN TO_DATE('{from_date}', 'YYYY-MM-DD')
                          AND TO_DATE('{to_date}', 'YYYY-MM-DD')
  AND OINV."CANCELED" = 'N'
  AND OINV."GSTTranTyp" = 'GA'
  AND INV1."ItemCode" NOT LIKE 'OTCH%'
ORDER BY
    OBPL."BPLName",
    OINV."DocDate",
    OINV."DocNum"
"""


# Upsert into the final table, keyed on (doc_entry, line_num), so re-running
# the same window never creates duplicate invoice lines and updates any
# invoice that was amended after a previous run picked it up.
TRANSFORM_SALES_INVOICE_SQL = """
INSERT INTO sap.sales_invoice_data (
    doc_entry,
    line_num,
    branch_name,
    sales_order_date,
    sales_order_number,
    invoice_date,
    invoice_number,
    customer_name,
    gstin,
    pan,
    customer_code,
    product_name,
    warehouse,
    branch_location,
    salesperson_name,
    item_group,
    item_code,
    sales_uom,
    quantity_sold,
    total_price_before_tax,
    currency,
    unit_price_after_tax,
    tax_amount,
    total_price_after_tax,
    discount_pct,
    invoice_total
)
SELECT
    NULLIF(TRIM("DocEntry"), '')::INTEGER,
    NULLIF(TRIM("LineNum"), '')::INTEGER,
    "Branch Name",

    CASE
        WHEN "Sales Order Date" IS NULL OR TRIM("Sales Order Date") = '' THEN NULL
        WHEN POSITION('/' IN "Sales Order Date") > 0 THEN TO_DATE("Sales Order Date", 'DD/MM/YY')
        ELSE TO_DATE("Sales Order Date", 'YYYY-MM-DD')
    END,

    NULLIF(TRIM("Sales Order Number"), '')::INTEGER,

    CASE
        WHEN "Invoice Date" IS NULL OR TRIM("Invoice Date") = '' THEN NULL
        WHEN POSITION('/' IN "Invoice Date") > 0 THEN TO_DATE("Invoice Date", 'DD/MM/YY')
        ELSE TO_DATE("Invoice Date", 'YYYY-MM-DD')
    END,

    NULLIF(TRIM("Invoice Number"), '')::INTEGER,
    "Customer Name",
    "GSTIN",
    "PAN",
    NULLIF(TRIM("Customer Code"), ''),
    "Product Name",
    "Warehouse",
    "Branch Location",
    "Salesperson Name",
    "Item Group",
    "Item Code",
    "Sales UoM",

    NULLIF(REGEXP_REPLACE(COALESCE("Quantity Sold", ''), '[^0-9.-]', '', 'g'), '')::NUMERIC,
    NULLIF(REGEXP_REPLACE(COALESCE("Total Price (Before Tax)", ''), '[^0-9.-]', '', 'g'), '')::NUMERIC,
    "Currency",
    NULLIF(REGEXP_REPLACE(COALESCE("Unit Price (After Tax)", ''), '[^0-9.-]', '', 'g'), '')::NUMERIC,
    NULLIF(REGEXP_REPLACE(COALESCE("Tax Amount", ''), '[^0-9.-]', '', 'g'), '')::NUMERIC,
    NULLIF(REGEXP_REPLACE(COALESCE("Total Price (After Tax)", ''), '[^0-9.-]', '', 'g'), '')::NUMERIC,
    NULLIF(REGEXP_REPLACE(COALESCE("Discount %", ''), '[^0-9.-]', '', 'g'), '')::NUMERIC,
    NULLIF(REGEXP_REPLACE(COALESCE("Invoice Total", ''), '[^0-9.-]', '', 'g'), '')::NUMERIC

FROM sap.sales_invoice_staging

ON CONFLICT (doc_entry, line_num) DO UPDATE SET
    row_updated_at           = now(),
    branch_name             = EXCLUDED.branch_name,
    sales_order_date        = EXCLUDED.sales_order_date,
    sales_order_number      = EXCLUDED.sales_order_number,
    invoice_date            = EXCLUDED.invoice_date,
    invoice_number          = EXCLUDED.invoice_number,
    customer_name           = EXCLUDED.customer_name,
    gstin                   = EXCLUDED.gstin,
    pan                     = EXCLUDED.pan,
    customer_code           = EXCLUDED.customer_code,
    product_name            = EXCLUDED.product_name,
    warehouse               = EXCLUDED.warehouse,
    branch_location         = EXCLUDED.branch_location,
    salesperson_name        = EXCLUDED.salesperson_name,
    item_group              = EXCLUDED.item_group,
    item_code               = EXCLUDED.item_code,
    sales_uom               = EXCLUDED.sales_uom,
    quantity_sold           = EXCLUDED.quantity_sold,
    total_price_before_tax  = EXCLUDED.total_price_before_tax,
    currency                = EXCLUDED.currency,
    unit_price_after_tax    = EXCLUDED.unit_price_after_tax,
    tax_amount              = EXCLUDED.tax_amount,
    total_price_after_tax   = EXCLUDED.total_price_after_tax,
    discount_pct            = EXCLUDED.discount_pct,
    invoice_total           = EXCLUDED.invoice_total;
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
        rolling_days = int(Variable.get("sales_invoice_rolling_days", default_var=DEFAULT_ROLLING_WINDOW_DAYS))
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


@audited("sales_invoice_load", "extract_hana_to_sales_invoice_staging")
def extract_hana_to_sales_invoice_staging():
    from_date, to_date = get_date_window()
    print(f"Starting Sales Invoice extraction from SAP HANA for window {from_date} to {to_date}...")

    hana_conn = BaseHook.get_connection(HANA_CONN_ID)

    hana = dbapi.connect(
        address=hana_conn.host,
        port=int(hana_conn.port),
        user=hana_conn.login,
        password=hana_conn.password
    )

    query = SALES_INVOICE_QUERY_TEMPLATE.format(from_date=from_date, to_date=to_date)
    df = pd.read_sql(query, hana)

    hana.close()

    print(f"Rows extracted from HANA: {len(df)}")
    print(f"Columns extracted: {list(df.columns)}")

    if df.empty:
        print("No sales invoice records found for this window. Skipping staging load.")
        return 0

    engine = get_postgres_engine()

    with engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE sap.sales_invoice_staging;"))

    df = df.astype(str)
    df = df.replace({"None": None, "nan": None, "NaT": None})

    df.to_sql(
        name="sales_invoice_staging",
        con=engine,
        schema="sap",
        if_exists="append",
        index=False,
        chunksize=5000,
        method="multi"
    )

    print("Sales Invoice staging load completed successfully.")

    return len(df)


@audited("sales_invoice_load", "transform_sales_invoice_staging_to_final")
def transform_sales_invoice_staging_to_final():
    print("Starting Sales Invoice upsert into final table...")

    engine = get_postgres_engine()

    with engine.begin() as conn:
        result = conn.execute(text("SELECT COUNT(*) FROM sap.sales_invoice_staging;"))
        staging_count = result.scalar()

        if not staging_count:
            print("Staging table is empty. Nothing to upsert.")
            return 0

        upsert_result = conn.execute(text(TRANSFORM_SALES_INVOICE_SQL))

    print("Sales Invoice final table upsert completed successfully.")

    return upsert_result.rowcount


with DAG(
    dag_id="sales_invoice_load",
    description="Load Sales Invoice line data from SAP HANA Query Manager SQL into PostgreSQL staging and final table (rolling window upsert)",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["sap", "hana", "postgres", "sales_invoice"],
) as dag:

    extract_to_staging = PythonOperator(
        task_id="extract_hana_to_sales_invoice_staging",
        python_callable=extract_hana_to_sales_invoice_staging,
    )

    transform_to_final = PythonOperator(
        task_id="transform_sales_invoice_staging_to_final",
        python_callable=transform_sales_invoice_staging_to_final,
    )

    extract_to_staging >> transform_to_final
