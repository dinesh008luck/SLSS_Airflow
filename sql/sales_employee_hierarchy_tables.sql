-- Run once against the Postgres database used by the postgres_slss connection.

DROP TABLE IF EXISTS sap.sales_employee_hierarchy_staging;
CREATE TABLE sap.sales_employee_hierarchy_staging (
    "EMP ID"                TEXT,
    "Salesperson Name"      TEXT,
    "Salesperson"           TEXT,
    "Employee Name"         TEXT,
    "Manager ID"            TEXT,
    "Manager Name"          TEXT,
    "Manager Salesperson"   TEXT,
    "Team Name"             TEXT,
    "Role in Team"          TEXT
);

-- No primary key here on purpose: an employee can appear more than once if
-- HTM1 has multiple team-membership rows for the same empID (the LEFT JOIN
-- to HTM1/OHTM can fan out). This is a straight truncate + reload mirror of
-- the HANA query, not a deduped dimension table.
CREATE TABLE IF NOT EXISTS sap.sales_employee_hierarchy (
    emp_id                    TEXT,
    salesperson_name          TEXT,
    salesperson               TEXT,
    employee_name             TEXT,
    manager_id                TEXT,
    manager_name              TEXT,
    manager_salesperson       TEXT,
    team_name                 TEXT,
    role_in_team              TEXT
);

GRANT USAGE ON SCHEMA sap TO slssairflow;

GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
    ON sap.sales_employee_hierarchy_staging TO slssairflow;

GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
    ON sap.sales_employee_hierarchy TO slssairflow;
