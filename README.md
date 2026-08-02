# SLSS SAP HANA to Postgres Pipelines

Airflow DAGs that extract data from SAP HANA (schema `SLSS_LIVE`) and load it
into Postgres (schema `sap`), for reporting/BI use.

## DAGs

| DAG file | Purpose | Schedule | Load pattern |
|---|---|---|---|
| `customer_master_load.py` | Customer master data | Manual | Truncate + reload |
| `sales_invoice_load.py` | Sales invoice line items | Manual | Rolling window (`sales_invoice_rolling_days`, default 3) + upsert |
| `incoming_payment_load.py` | Incoming payment / receipts | Manual | Rolling window (`incoming_payment_rolling_days`, default 3) + upsert |
| `invoice_aging_load.py` | Invoice aging / collections | Manual | Rolling window (`invoice_aging_rolling_days`, default 90) OR still-unpaid + upsert |
| `bp_target_load.py` | Sales target (BP Target UDT) | Daily | Current period only, staging replace + append-only history |
| `item_group_master_load.py` | Item group reference data | Manual | Truncate + reload |
| `sales_employee_hierarchy_load.py` | Sales employee / team / manager hierarchy | Manual | Truncate + reload |
| `open_receivables_load.py` | Currently outstanding AR invoices | Hourly | Truncate + reload |

## Setup

1. Run every file in `sql/` once against the Postgres database used by the
   `postgres_slss` Airflow connection (see comments in each file — some also
   include the `GRANT` statements the connecting role needs).
2. Copy everything in `dags/` into your Airflow `dags/` folder.
3. Confirm the `sap_hana` and `postgres_slss` Airflow connections are
   configured (Admin → Connections).

## Configuration (Airflow Variables)

These control the rolling windows without touching code:

```
airflow variables set sales_invoice_rolling_days 3
airflow variables set incoming_payment_rolling_days 3
airflow variables set invoice_aging_rolling_days 90
```

## Observability

Every task in every DAG writes one row to `sap.load_audit` on completion
(success with row count, or failure with the error message):

```sql
SELECT dag_id, task_id, status, rows_affected, started_at, finished_at
FROM sap.load_audit
ORDER BY started_at DESC
LIMIT 20;
```

## Notes

- All HANA tables are qualified with the `"SLSS_LIVE"` schema throughout.
- `sales_invoice_data`, `incoming_payment_data`, and `invoice_aging_data`
  upsert on a stable key (`doc_entry` [+ `line_num` for invoice lines]) —
  safe to re-run.
- `bp_target_load.py` resolves the current sales-target period dynamically
  via `OFPR`/`@ESPL_MD_BPTARGET` rather than a hardcoded `Code` prefix, so
  it needs no monthly maintenance.
