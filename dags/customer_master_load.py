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


CUSTOMER_MASTER_QUERY = """
WITH PanData AS (
    SELECT
        c7."CardCode",
        c7."TaxId0" AS "PAN",
        c7."TaxId14" AS "ITR_FILING",
        c7."TaxId6" AS "TAN",
        ROW_NUMBER() OVER (
            PARTITION BY c7."CardCode"
            ORDER BY CASE WHEN IFNULL(c7."TaxId0",'') <> '' THEN 0 ELSE 1 END, c7."TaxId0"
        ) AS rn
    FROM "SLSS_LIVE"."CRD7" c7
),
RankedData AS (
    SELECT
        T5."GroupName" AS "Customer Type",
        T0."CardCode" AS "BP Code",
        T1."GlblLocNum" AS "UniqueCusCode",
        T0."CardName" AS "Customer Name",
        T0."CardFName" AS "Legal Name of Business",
        T0."AliasName" AS "Trade Name",
        T0."ConnBP" AS "Connected BP Code",
        VC."CardName" AS "Connected BP Name",
        T3."FirstName" AS "Contact Person Name",
        T1."Address" AS "Address Name",
        T1."Building" AS "Address Line 1",
        T1."Street" AS "Address Line 2",
        T7."Name" AS "Country/Region",
        T6."Name" AS "State",
        T1."ZipCode" AS "Pin Code",
        '' AS "Taluka",
        T1."City" AS "District",
        P."PAN" AS "PAN",
        P."ITR_FILING" AS "ITR Filing",
        P."TAN" AS "TAN",
        '' AS "Aadhar No",
        T1."GSTRegnNo" AS "GSTIN",
        CASE CAST(T1."GSTType" AS NVARCHAR(5))
            WHEN 'C' THEN 'Casual Taxable Person'
            WHEN 'L' THEN 'Composition Levy'
            WHEN 'G' THEN 'Government Department or PSU'
            WHEN 'N' THEN 'Non Resident Taxable Person'
            WHEN 'R' THEN 'Regular/TDS/ISD'
            WHEN 'U' THEN 'UN Agency or Embassy'
            ELSE CAST(T1."GSTType" AS NVARCHAR(5))
        END AS "GST Type",
        T3."Cellolar" AS "Mobile No",
        T3."Tel2" AS "Whatsapp No.",
        T3."E_MailL" AS "Email",
        COALESCE(G."ExtraDays", 0) AS "Credit Days",
        '₹ ' || CAST(COALESCE(T0."CreditLine", 0) AS NVARCHAR(20)) AS "Credit Limit",
        CASE
            WHEN COALESCE(T0."CreditLine", 0) > 0 THEN 'Target'
            ELSE 'Non Target'
        END AS "Customer Category",
        T9."POTENTIAL" AS "Potential",
        T9."TGTQTY" AS "Target",
        T0."QryGroup3" AS "Channel",
        T0."CreateDate" AS "Date of Creation",

        CASE T0."U_CUSTSTTS"
            WHEN 'A' THEN 'A - Active - Active & GST Active'
            WHEN 'B' THEN 'B - Active - PAN Operative & NOT Specified'
            WHEN 'C' THEN 'C - Active - Temporary'
            WHEN 'D' THEN 'D - Inactive - Due to Credit Issues'
            WHEN 'E' THEN 'E - Inactive - Due to Duplicate Ledger'
            WHEN 'F' THEN 'F - Inactive - Due to GST Inactive/Cancelled/Suspended'
            WHEN 'G' THEN 'G - Inactive - Due to PAN Inoperative/Specified'
            WHEN 'H' THEN 'H - Inactive - Others'
            WHEN 'I' THEN 'I - Active - Temporary - Due to PAN Inoperative'
            WHEN 'J' THEN 'J - Active - Temporary - Due to PAN Specified'
            WHEN 'N' THEN 'N - Not Applicable'
            ELSE T0."U_CUSTSTTS"
        END AS "Status",

        (
            CASE
                WHEN IFNULL(P."PAN", '') = '' THEN 'PAN Missing'
                WHEN LENGTH(P."PAN") <> 10 THEN 'PAN Format Error'
                ELSE ''
            END
        )
        ||
        (
            CASE
                WHEN IFNULL(P."TAN", '') = '' THEN ' | TAN Missing'
                WHEN LENGTH(P."TAN") <> 10 THEN ' | TAN Format Error'
                ELSE ''
            END
        )
        ||
        (
            CASE
                WHEN IFNULL(P."ITR_FILING", '') = '' THEN ' | ITR Missing'
                ELSE ''
            END
        )
        ||
        (
            CASE
                WHEN IFNULL(T1."GSTRegnNo", '') = '' THEN ' | GSTIN Missing'
                WHEN LENGTH(T1."GSTRegnNo") <> 15 THEN ' | GSTIN Format Error'
                ELSE ''
            END
        ) AS "Document Status Remark",

        T4."SlpName" AS "Sales Employee Name",
        COALESCE(T8."ExtEmpNo" || '-' || T4."SlpName", T4."SlpName") AS "Salesman (Master)",
        T8."ExtEmpNo" AS "Salesman Emp Code",
        T4."SlpCode" AS "Salesman SlpCode",
        wt."WTCode" AS "WTax Code",
        T0."TypWTReprt" AS "WTax Report Type",
        COALESCE(T0."Balance", 0) AS "Current O/S",

        ROW_NUMBER() OVER (
            PARTITION BY T0."CardCode"
            ORDER BY T0."CreateDate" DESC
        ) AS RowNum

    FROM "SLSS_LIVE"."OCRD" T0
    LEFT JOIN "SLSS_LIVE"."CRD1" T1
        ON T0."CardCode" = T1."CardCode"
       AND T1."AdresType" = 'B'
    LEFT JOIN PanData P
        ON T0."CardCode" = P."CardCode"
       AND P.rn = 1
    LEFT JOIN "SLSS_LIVE"."OCPR" T3
        ON T0."CardCode" = T3."CardCode"
    LEFT JOIN "SLSS_LIVE"."OSLP" T4
        ON T0."SlpCode" = T4."SlpCode"
    LEFT JOIN "SLSS_LIVE"."OHEM" T8
        ON T8."salesPrson" = T4."SlpCode"
    LEFT JOIN "SLSS_LIVE"."OCRG" T5
        ON T0."GroupCode" = T5."GroupCode"
    LEFT JOIN "SLSS_LIVE"."OCST" T6
        ON T1."State" = T6."Code"
       AND T1."Country" = T6."Country"
    LEFT JOIN "SLSS_LIVE"."OCRY" T7
        ON T1."Country" = T7."Code"
    LEFT JOIN "SLSS_LIVE"."OCTG" G
        ON T0."GroupNum" = G."GroupNum"
    LEFT JOIN "SLSS_LIVE"."OCRD" VC
        ON T0."ConnBP" = VC."CardCode"
    LEFT JOIN "SLSS_LIVE"."CRD4" c4
        ON c4."CardCode" = T0."CardCode"
    LEFT JOIN "SLSS_LIVE"."OWHT" wt
        ON wt."WTCode" = c4."WTCode"
    LEFT JOIN (
        SELECT
            S0."CardCode",
            S1."CRLIMIT",
            S1."POTENTIAL",
            S1."TGTQTY"
        FROM (
            SELECT OINV."CardCode"
            FROM "SLSS_LIVE"."OINV"
            INNER JOIN "SLSS_LIVE"."OCRD"
                ON OINV."CardCode" = OCRD."CardCode"
            WHERE OINV."DocStatus" = 'O'
              AND OCRD."GroupCode" <> 104
            GROUP BY OINV."CardCode"
        ) S0
        LEFT JOIN (
            SELECT
                T1."U_BPCODE" AS "CardCode",
                SUM(T2."U_QTY") AS "TGTQTY",
                SUM(T2."U_VALUES") AS "CRLIMIT",
                SUM(T2."U_PTNAMT") AS "POTENTIAL"
            FROM "SLSS_LIVE"."OFPR" A
            INNER JOIN "SLSS_LIVE"."@ESPL_MD_BPTARGET" T1
                ON A."AbsEntry" = T1."U_PERIODABS"
            INNER JOIN "SLSS_LIVE"."@ESPL_MR_BPTARGET" T2
                ON T1."Code" = T2."Code"
            WHERE CURRENT_DATE BETWEEN A."F_RefDate" AND A."T_RefDate"
            GROUP BY T1."U_BPCODE"
        ) S1
            ON S0."CardCode" = S1."CardCode"
    ) T9
        ON T0."CardCode" = T9."CardCode"
    WHERE T0."CardType" = 'C'
)

SELECT
    "Customer Type",
    "BP Code",
    "UniqueCusCode",
    "Customer Name",
    "Legal Name of Business",
    "Trade Name",
    "Connected BP Code",
    "Connected BP Name",
    "Contact Person Name",
    "Address Name",
    "Address Line 1",
    "Address Line 2",
    "Country/Region",
    "State",
    "Pin Code",
    "Taluka",
    "District",
    "PAN",
    "ITR Filing",
    "TAN",
    "Aadhar No",
    "GSTIN",
    "GST Type",
    "Mobile No",
    "Whatsapp No.",
    "Email",
    "Credit Days",
    "Credit Limit",
    "Customer Category",
    "Potential",
    "Target",
    "Channel",
    "Date of Creation",
    "Status",
    "Document Status Remark",
    "Sales Employee Name",
    "Salesman (Master)",
    "Salesman Emp Code",
    "Salesman SlpCode",
    "WTax Code",
    "WTax Report Type",
    "Current O/S"
FROM RankedData
WHERE RowNum = 1
ORDER BY "Date of Creation" ASC
"""


TRANSFORM_CUSTOMER_MASTER_SQL = """
TRUNCATE TABLE sap.customer_master_data;

INSERT INTO sap.customer_master_data (
    customer_code,
    unique_customer_code,
    customer_type,
    customer_name,
    legal_name_of_business,
    trade_name,
    connected_bp_code,
    connected_bp_name,
    contact_person_name,
    address_name,
    address_line_1,
    address_line_2,
    country_region,
    state,
    pin_code,
    taluka,
    district,
    pan,
    itr_filing,
    tan,
    aadhar_no,
    gstin,
    gst_type,
    mobile_no,
    whatsapp_no,
    email,
    credit_days,
    credit_limit,
    customer_category,
    potential,
    target,
    channel,
    date_of_creation,
    status,
    document_status_remark,
    sales_employee_name,
    salesman_master,
    salesman_emp_code,
    salesman_slpcode,
    wtax_code,
    wtax_report_type,
    current_os
)
SELECT
    NULLIF(TRIM("BP Code"), '') AS customer_code,
    NULLIF(TRIM("UniqueCusCode"), '') AS unique_customer_code,
    "Customer Type",
    "Customer Name",
    "Legal Name of Business",
    "Trade Name",
    "Connected BP Code",
    "Connected BP Name",
    "Contact Person Name",
    "Address Name",
    "Address Line 1",
    "Address Line 2",
    "Country/Region",
    "State",
    "Pin Code",
    "Taluka",
    "District",
    "PAN",
    "ITR Filing",
    "TAN",
    "Aadhar No",
    "GSTIN",
    "GST Type",
    "Mobile No",
    "Whatsapp No.",
    "Email",

    NULLIF(REGEXP_REPLACE(COALESCE("Credit Days", ''), '[^0-9-]', '', 'g'), '')::INTEGER,

    NULLIF(
        REGEXP_REPLACE(COALESCE("Credit Limit", ''), '[^0-9.-]', '', 'g'),
        ''
    )::NUMERIC,

    "Customer Category",

    NULLIF(
        REGEXP_REPLACE(COALESCE("Potential", ''), '[^0-9.-]', '', 'g'),
        ''
    )::NUMERIC,

    NULLIF(
        REGEXP_REPLACE(COALESCE("Target", ''), '[^0-9.-]', '', 'g'),
        ''
    )::NUMERIC,

    "Channel",

    CASE
        WHEN "Date of Creation" IS NULL OR TRIM("Date of Creation") = '' THEN NULL
        WHEN POSITION('/' IN "Date of Creation") > 0 THEN TO_DATE("Date of Creation", 'DD/MM/YY')
        ELSE TO_DATE("Date of Creation", 'YYYY-MM-DD')
    END,

    "Status",
    "Document Status Remark",
    "Sales Employee Name",
    "Salesman (Master)",
    "Salesman Emp Code",
    "Salesman SlpCode",
    "WTax Code",
    "WTax Report Type",

    NULLIF(
        REGEXP_REPLACE(COALESCE("Current O/S", ''), '[^0-9.-]', '', 'g'),
        ''
    )::NUMERIC

FROM sap.customer_master_staging;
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
        # Audit logging must never break the actual pipeline.
        print(f"WARNING: failed to write load_audit row: {audit_err}")


def audited(dag_id, task_id):
    """Wraps a task function (no args, optionally returns a row count) so
    every run writes one row to sap.load_audit — success with the row
    count, or failure with the error message — without changing the
    function's own logic."""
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


@audited("customer_master_load", "extract_hana_to_customer_staging")
def extract_hana_to_customer_staging():
    print("Starting Customer Master extraction from SAP HANA...")

    hana_conn = BaseHook.get_connection(HANA_CONN_ID)

    hana = dbapi.connect(
        address=hana_conn.host,
        port=int(hana_conn.port),
        user=hana_conn.login,
        password=hana_conn.password
    )

    df = pd.read_sql(CUSTOMER_MASTER_QUERY, hana)

    hana.close()

    print(f"Rows extracted from HANA: {len(df)}")
    print(f"Columns extracted: {list(df.columns)}")

    if df.empty:
        raise ValueError("No customer master records found from SAP HANA query.")

    engine = get_postgres_engine()

    with engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE sap.customer_master_staging;"))

    df = df.astype(str)
    df = df.replace({"None": None, "nan": None, "NaT": None})

    df.to_sql(
        name="customer_master_staging",
        con=engine,
        schema="sap",
        if_exists="append",
        index=False,
        chunksize=5000,
        method="multi"
    )

    print("Customer Master staging load completed successfully.")

    return len(df)


@audited("customer_master_load", "transform_customer_master_staging_to_final")
def transform_customer_master_staging_to_final():
    print("Starting Customer Master transformation into final table...")

    engine = get_postgres_engine()

    with engine.begin() as conn:
        result = conn.execute(text(TRANSFORM_CUSTOMER_MASTER_SQL))

    print("Customer Master final table load completed successfully.")

    return result.rowcount


with DAG(
    dag_id="customer_master_load",
    description="Load Customer Master from SAP HANA Query Manager SQL into PostgreSQL staging and final table",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["sap", "hana", "postgres", "customer_master"],
) as dag:

    extract_to_staging = PythonOperator(
        task_id="extract_hana_to_customer_staging",
        python_callable=extract_hana_to_customer_staging,
    )

    transform_to_final = PythonOperator(
        task_id="transform_customer_master_staging_to_final",
        python_callable=transform_customer_master_staging_to_final,
    )

    extract_to_staging >> transform_to_final
