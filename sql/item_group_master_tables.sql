-- Run once against the Postgres database used by the postgres_slss connection.

DROP TABLE IF EXISTS sap.item_group_staging;
CREATE TABLE sap.item_group_staging (
    "ItmsGrpCod"   TEXT,
    "ItmsGrpNam"   TEXT,
    "U_GRPPRFIX"   TEXT
);

CREATE TABLE IF NOT EXISTS sap.item_group_master (
    item_group_code    INTEGER PRIMARY KEY,
    item_group_name    TEXT,
    group_prefix        TEXT
);

GRANT USAGE ON SCHEMA sap TO slssairflow;

GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
    ON sap.item_group_staging TO slssairflow;

GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
    ON sap.item_group_master TO slssairflow;
