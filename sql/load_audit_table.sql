-- Run once against the Postgres database used by the postgres_slss connection.
-- One row gets written per task run (both extract and transform/final tasks,
-- across all 8 DAGs), so this table becomes a single place to see "how did
-- every pipeline do" without digging through Airflow logs one DAG at a time.

CREATE TABLE IF NOT EXISTS sap.load_audit (
    id               BIGSERIAL PRIMARY KEY,
    dag_id           TEXT NOT NULL,
    task_id          TEXT NOT NULL,
    run_id           TEXT,
    started_at       TIMESTAMP NOT NULL,
    finished_at      TIMESTAMP NOT NULL DEFAULT now(),
    status           TEXT NOT NULL,          -- 'success' or 'failed'
    rows_affected    INTEGER,                -- rows extracted (extract tasks) or rows inserted/updated (transform tasks)
    error_message    TEXT
);

CREATE INDEX IF NOT EXISTS idx_load_audit_dag_task_time
    ON sap.load_audit (dag_id, task_id, started_at DESC);

GRANT USAGE ON SCHEMA sap TO slssairflow;

GRANT SELECT, INSERT
    ON sap.load_audit TO slssairflow;

GRANT USAGE, SELECT, UPDATE
    ON SEQUENCE sap.load_audit_id_seq TO slssairflow;
