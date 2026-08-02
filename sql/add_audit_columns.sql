-- Run once against the Postgres database used by the postgres_slss connection.
-- Adds row_created_at / row_updated_at to the 7 final tables that don't
-- already have equivalent audit columns. sap.bp_target_history already has
-- snapshot_date + loaded_at serving this purpose, so it's intentionally
-- left out here.
--
-- DEFAULT now() means existing rows get backfilled with the current
-- timestamp at ALTER time (not their true original load time, since that
-- was never captured) — from this point forward both columns will be
-- accurate.

ALTER TABLE sap.customer_master_data
    ADD COLUMN IF NOT EXISTS row_created_at TIMESTAMP NOT NULL DEFAULT now(),
    ADD COLUMN IF NOT EXISTS row_updated_at TIMESTAMP NOT NULL DEFAULT now();

ALTER TABLE sap.sales_invoice_data
    ADD COLUMN IF NOT EXISTS row_created_at TIMESTAMP NOT NULL DEFAULT now(),
    ADD COLUMN IF NOT EXISTS row_updated_at TIMESTAMP NOT NULL DEFAULT now();

ALTER TABLE sap.incoming_payment_data
    ADD COLUMN IF NOT EXISTS row_created_at TIMESTAMP NOT NULL DEFAULT now(),
    ADD COLUMN IF NOT EXISTS row_updated_at TIMESTAMP NOT NULL DEFAULT now();

ALTER TABLE sap.invoice_aging_data
    ADD COLUMN IF NOT EXISTS row_created_at TIMESTAMP NOT NULL DEFAULT now(),
    ADD COLUMN IF NOT EXISTS row_updated_at TIMESTAMP NOT NULL DEFAULT now();

ALTER TABLE sap.item_group_master
    ADD COLUMN IF NOT EXISTS row_created_at TIMESTAMP NOT NULL DEFAULT now(),
    ADD COLUMN IF NOT EXISTS row_updated_at TIMESTAMP NOT NULL DEFAULT now();

ALTER TABLE sap.sales_employee_hierarchy
    ADD COLUMN IF NOT EXISTS row_created_at TIMESTAMP NOT NULL DEFAULT now(),
    ADD COLUMN IF NOT EXISTS row_updated_at TIMESTAMP NOT NULL DEFAULT now();

ALTER TABLE sap.open_receivables
    ADD COLUMN IF NOT EXISTS row_created_at TIMESTAMP NOT NULL DEFAULT now(),
    ADD COLUMN IF NOT EXISTS row_updated_at TIMESTAMP NOT NULL DEFAULT now();
