-- Run once against the Postgres database used by the postgres_slss connection.

DROP TABLE IF EXISTS sap.open_receivables_staging;
CREATE TABLE sap.open_receivables_staging (
    "DocEntry"             TEXT,
    "Branch"               TEXT,
    "Doc. No."             TEXT,
    "Document Date"        TEXT,
    "BP Code"               TEXT,
    "BP Name"               TEXT,
    "Salesman Emp Code"     TEXT,
    "Salesman"              TEXT,
    "Due Date"              TEXT,
    "Pending Days"          TEXT,
    "Original Amount"       TEXT,
    "Balance Due"           TEXT
);

CREATE TABLE IF NOT EXISTS sap.open_receivables (
    doc_entry            INTEGER PRIMARY KEY,
    branch                TEXT,
    doc_no                INTEGER,
    document_date         DATE,
    bp_code                TEXT,
    bp_name                TEXT,
    salesman_emp_code      TEXT,
    salesman               TEXT,
    due_date               DATE,
    pending_days           INTEGER,
    original_amount        NUMERIC,
    balance_due            NUMERIC
);

GRANT USAGE ON SCHEMA sap TO slssairflow;

GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
    ON sap.open_receivables_staging TO slssairflow;

GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
    ON sap.open_receivables TO slssairflow;
