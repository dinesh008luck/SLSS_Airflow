-- Run once against the Postgres database used by the postgres_slss connection.

-- 1) Staging table.
-- Column names/order must match the DataFrame produced by
-- INVOICE_AGING_QUERY_TEMPLATE in invoice_aging_load.py exactly.
DROP TABLE IF EXISTS sap.invoice_aging_staging;

CREATE TABLE sap.invoice_aging_staging (
    "DocEntry"                      TEXT,
    "Branch"                        TEXT,
    "Sales Person"                  TEXT,
    "Invoice Type"                  TEXT,
    "Customer Code"                 TEXT,
    "Customer Name"                 TEXT,
    "Invoice Month"                 TEXT,
    "Invoice Date"                  TEXT,
    "Invoice No."                   TEXT,
    "SAP Doc No"                    TEXT,
    "Invoice Qty"                   TEXT,
    "Invoice Amount"                TEXT,
    "Current Pending Due"           TEXT,
    "Actual Due Date"               TEXT,
    "Bill Status"                   TEXT,
    "Actual Payment Date"           TEXT,
    "Payment Days Taken"            TEXT,
    "Current Overdue Days"          TEXT,
    "Paid/OS Less Than 45 Days"     TEXT,
    "Paid/OS More Than 45 Days"     TEXT
);

-- 2) Final table.
-- Primary key on doc_entry is required for the
-- ON CONFLICT (doc_entry) DO UPDATE upsert in the DAG to work.
-- Note: bill_status, payment_days_taken, current_overdue_days, and the two
-- "Paid/OS" buckets are all recomputed against CURRENT_DATE on every run,
-- so existing rows are expected to change on re-runs even when nothing
-- about the underlying invoice changed in SAP.
CREATE TABLE IF NOT EXISTS sap.invoice_aging_data (
    doc_entry                 INTEGER NOT NULL PRIMARY KEY,
    branch                     TEXT,
    sales_person               TEXT,
    invoice_type                TEXT,
    customer_code               TEXT,
    customer_name               TEXT,
    invoice_month                TEXT,
    invoice_date                 DATE,
    invoice_no                   TEXT,
    sap_doc_no                    INTEGER,
    invoice_qty                  NUMERIC,
    invoice_amount               NUMERIC,
    current_pending_due          NUMERIC,
    actual_due_date              DATE,
    bill_status                   TEXT,
    actual_payment_date          DATE,
    payment_days_taken           INTEGER,
    current_overdue_days         INTEGER,
    paid_os_lt_45_days           NUMERIC,
    paid_os_gt_45_days           NUMERIC
);

-- 3) Grants (same role used for the other sap.* tables).
GRANT USAGE ON SCHEMA sap TO slssairflow;

GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
    ON sap.invoice_aging_staging TO slssairflow;

GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
    ON sap.invoice_aging_data TO slssairflow;
