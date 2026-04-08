# Databricks notebook source
# MAGIC %md
# MAGIC ## STEP 10.1 — CREATE GOLD SCHEMA

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS gold;

# COMMAND ----------

# MAGIC %md
# MAGIC ## STEP 10.2 — PAYROLL SUMMARY (VERY IMPORTANT)

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG hive_metastore;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW gold.dept_payroll_summary AS
# MAGIC SELECT 
# MAGIC     department_name,
# MAGIC     location,
# MAGIC     SUM(total_monthly_compensation) AS total_payroll
# MAGIC FROM silver.employees_enriched
# MAGIC GROUP BY department_name, location;

# COMMAND ----------

# MAGIC %md
# MAGIC ## STEP 10.3 — HEADCOUNT VS BUDGET

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW gold.headcount_vs_budget AS
# MAGIC SELECT 
# MAGIC     d.department_name,
# MAGIC     COUNT(e.employee_id) AS actual_headcount,
# MAGIC     d.head_count_budget,
# MAGIC     (COUNT(e.employee_id) - d.head_count_budget) AS variance
# MAGIC FROM silver.employees_enriched e
# MAGIC JOIN bronze.departments d
# MAGIC ON e.department_id = d.department_id
# MAGIC GROUP BY d.department_name, d.head_count_budget;

# COMMAND ----------

# MAGIC %md
# MAGIC ## STEP 10.4 — VERIFY GOLD DATA

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM gold.dept_payroll_summary;
# MAGIC SELECT * FROM gold.headcount_vs_budget;

# COMMAND ----------

# MAGIC %md
# MAGIC STEP 10.5 — GO TO DATABRICKS SQL