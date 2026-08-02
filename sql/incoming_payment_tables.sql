-- Run once against the Postgres database used by the postgres_slss connection.

-- 1) Staging table.
-- Column names/order must match the DataFrame produced by
-- INCOMING_PAYMENT_QUERY_TEMPLATE in incoming_payment_load.py exactly.
DROP TABLE IF EXISTS sap.incoming_payment_staging;

CREATE TABLE sap.incoming_payment_staging (
    "DocEntry"                      TEXT,
    "Branch Name"                   TEXT,
    "Entry Created Date"            TEXT,
    "Created By User"               TEXT,
    "Incoming Payment No"           TEXT,
    "Posting Date"                  TEXT,
    "Document Date"                 TEXT,
    "Customer Code"                 TEXT,
    "Customer Name"                 TEXT,
    "Sales Person"                  TEXT,
    "Amount Received"               TEXT,
    "Mode of Payment"               TEXT,
    "Bank GL Code"                  TEXT,
    "Bank GL Name"                  TEXT,
    "Transfer Date"                 TEXT,
    "Bank Reference No"             TEXT,
    "Remarks"                       TEXT,
    "Transfer Reference Details"    TEXT
);

-- 2) Final table.
-- Primary key on doc_entry is required for the
-- ON CONFLICT (doc_entry) DO UPDATE upsert in the DAG to work.
CREATE TABLE IF NOT EXISTS sap.incoming_payment_data (
    doc_entry                    INTEGER NOT NULL PRIMARY KEY,
    branch_name                  TEXT,
    entry_created_date           DATE,
    created_by_user              TEXT,
    incoming_payment_no          INTEGER,
    posting_date                 DATE,
    document_date                DATE,
    customer_code                TEXT,
    customer_name                TEXT,
    sales_person                 TEXT,
    amount_received              NUMERIC,
    mode_of_payment              TEXT,
    bank_gl_code                 TEXT,
    bank_gl_name                 TEXT,
    transfer_date                DATE,
    bank_reference_no            TEXT,
    remarks                      TEXT,
    transfer_reference_details   TEXT
);

-- 3) Grants (same role used for customer_master_* and sales_invoice_*).
GRANT USAGE ON SCHEMA sap TO slssairflow;

GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
    ON sap.incoming_payment_staging TO slssairflow;

GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
    ON sap.incoming_payment_data TO slssairflow;
