-- Databricks notebook source


CREATE SCHEMA IF NOT EXISTS hr_catalog.bronze;
CREATE SCHEMA IF NOT EXISTS hr_catalog.silver;
CREATE SCHEMA IF NOT EXISTS hr_catalog.gold;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## STEP 2 — CREATE PII MASKING FUNCTION

-- COMMAND ----------


CREATE OR REPLACE FUNCTION hr_catalog.silver.mask_pii(value STRING)
RETURN CASE
    WHEN is_member('pii_hr_access') THEN value
    ELSE NULL
END;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## STEP 3 — APPLY COLUMN MASKING

-- COMMAND ----------

-- Copy Silver table into Unity Catalog

CREATE OR REPLACE TABLE hr_catalog.silver.employees_enriched AS
SELECT * FROM hive_metastore.silver.employees_enriched;

-- COMMAND ----------

-- Mask full_name
ALTER TABLE hr_catalog.silver.employees_enriched
ALTER COLUMN full_name
SET MASK hr_catalog.silver.mask_pii;

-- Mask email
ALTER TABLE hr_catalog.silver.employees_enriched
ALTER COLUMN email
SET MASK hr_catalog.silver.mask_pii;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## STEP 4 — ROW LEVEL SECURITY

-- COMMAND ----------

CREATE OR REPLACE FUNCTION hr_catalog.silver.dept_filter(dept_id STRING)
RETURN is_member('admin')
   OR dept_id = current_user();

-- COMMAND ----------

ALTER TABLE hr_catalog.silver.employees_enriched
SET ROW FILTER hr_catalog.silver.dept_filter
ON (department_id);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## STEP 5 — GRANT ACCESS TO ANALYTICS TEAM

-- COMMAND ----------

CREATE OR REPLACE VIEW hr_catalog.gold.dept_payroll_summary AS
SELECT * FROM hive_metastore.gold.dept_payroll_summary;

-- COMMAND ----------

GRANT SELECT ON VIEW hr_catalog.gold.dept_payroll_summary
TO `hr_analytics`;