-- Run once against the Postgres database used by the postgres_slss connection.

-- 1) Staging table.
-- Column names/order must match the DataFrame produced by SALES_INVOICE_QUERY_TEMPLATE
-- in sales_invoice_load.py exactly (pandas/SQLAlchemy quote identifiers verbatim,
-- including spaces and mixed case). Everything lands as TEXT here; typing/cleanup
-- happens in the INSERT ... SELECT that follows during the upsert step.
DROP TABLE IF EXISTS sap.sales_invoice_staging;

CREATE TABLE sap.sales_invoice_staging (
    "DocEntry"                      TEXT,
    "LineNum"                       TEXT,
    "Branch Name"                   TEXT,
    "Sales Order Date"              TEXT,
    "Sales Order Number"            TEXT,
    "Invoice Date"                  TEXT,
    "Invoice Number"                TEXT,
    "Customer Name"                 TEXT,
    "GSTIN"                         TEXT,
    "PAN"                           TEXT,
    "Customer Code"                 TEXT,
    "Product Name"                  TEXT,
    "Warehouse"                     TEXT,
    "Branch Location"               TEXT,
    "Salesperson Name"              TEXT,
    "Item Group"                    TEXT,
    "Item Code"                     TEXT,
    "Sales UoM"                     TEXT,
    "Quantity Sold"                 TEXT,
    "Total Price (Before Tax)"      TEXT,
    "Currency"                      TEXT,
    "Unit Price (After Tax)"        TEXT,
    "Tax Amount"                    TEXT,
    "Total Price (After Tax)"       TEXT,
    "Discount %"                    TEXT,
    "Invoice Total"                 TEXT
);

-- 2) Final table.
-- Primary key on (doc_entry, line_num) is required for the
-- ON CONFLICT (doc_entry, line_num) DO UPDATE upsert in the DAG to work.
CREATE TABLE IF NOT EXISTS sap.sales_invoice_data (
    doc_entry               INTEGER NOT NULL,
    line_num                INTEGER NOT NULL,
    branch_name              TEXT,
    sales_order_date         DATE,
    sales_order_number       INTEGER,
    invoice_date             DATE,
    invoice_number           INTEGER,
    customer_name            TEXT,
    gstin                    TEXT,
    pan                      TEXT,
    customer_code            TEXT,
    product_name             TEXT,
    warehouse                TEXT,
    branch_location          TEXT,
    salesperson_name         TEXT,
    item_group               TEXT,
    item_code                TEXT,
    sales_uom                TEXT,
    quantity_sold            NUMERIC,
    total_price_before_tax   NUMERIC,
    currency                 TEXT,
    unit_price_after_tax     NUMERIC,
    tax_amount               NUMERIC,
    total_price_after_tax    NUMERIC,
    discount_pct             NUMERIC,
    invoice_total            NUMERIC,
    PRIMARY KEY (doc_entry, line_num)
);

-- 3) Grants (same role that already has access to customer_master_*).
GRANT USAGE ON SCHEMA sap TO slssairflow;

GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
    ON sap.sales_invoice_staging TO slssairflow;

GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
    ON sap.sales_invoice_data TO slssairflow;
