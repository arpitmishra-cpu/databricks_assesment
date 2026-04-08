# Databricks notebook source
employees_df = spark.read.csv("/FileStore/tables/hr/raw/employees-1.csv", header=True, inferSchema=True)

salaries_df = spark.read.csv("/FileStore/tables/hr/raw/salaries.csv", header=True, inferSchema=True)

departments_df = spark.read.csv("/FileStore/tables/hr/raw/departments.csv", header=True, inferSchema=True)

# COMMAND ----------

# MAGIC %md
# MAGIC # VERIFY DATA

# COMMAND ----------

employees_df.display()
salaries_df.display()
departments_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # ADD METADATA COLUMNS

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, input_file_name

employees_df = employees_df.withColumn("_ingested_at", current_timestamp()) \
                           .withColumn("_source_file", input_file_name())

salaries_df = salaries_df.withColumn("_ingested_at", current_timestamp()) \
                         .withColumn("_source_file", input_file_name())

departments_df = departments_df.withColumn("_ingested_at", current_timestamp()) \
                               .withColumn("_source_file", input_file_name())

# COMMAND ----------

# MAGIC %md
# MAGIC # Creating Bronze table

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS bronze;

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit

employees_df = employees_df.withColumn("_ingested_at", current_timestamp()) \
                           .withColumn("_source_file", lit("employees_file"))

salaries_df = salaries_df.withColumn("_ingested_at", current_timestamp()) \
                         .withColumn("_source_file", lit("salaries_file"))

departments_df = departments_df.withColumn("_ingested_at", current_timestamp()) \
                               .withColumn("_source_file", lit("departments_file"))

# COMMAND ----------

# MAGIC %md
# MAGIC # step4.1--> READ EMPLOYEES FILE

# COMMAND ----------

employees_df = spark.read.csv(
    "/FileStore/tables/hr/raw/employees-1.csv",
    header=True,
    inferSchema=True
)

display(employees_df)

# COMMAND ----------

# MAGIC %md
# MAGIC # Step 4.2---> READ SALARIES FILE

# COMMAND ----------

salaries_df = spark.read.csv(
    "/FileStore/tables/hr/raw/salaries.csv",
    header=True,
    inferSchema=True
)

display(salaries_df)

# COMMAND ----------

# MAGIC %md
# MAGIC # Step 4.3 ---> READ DEPARTMENTS FILE

# COMMAND ----------

departments_df = spark.read.csv(
    "/FileStore/tables/hr/raw/departments.csv",
    header=True,
    inferSchema=True
)

display(departments_df)

# COMMAND ----------

# MAGIC %md
# MAGIC # Step 4.4 --> VERIFY SCHEMA

# COMMAND ----------

employees_df.printSchema()
salaries_df.printSchema()
departments_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC # STEP 5 — Add Metadata Columns

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit

employees_df = employees_df.withColumn("_ingested_at", current_timestamp()) \
                           .withColumn("_source_file", lit("employees_file"))

salaries_df = salaries_df.withColumn("_ingested_at", current_timestamp()) \
                         .withColumn("_source_file", lit("salaries_file"))

departments_df = departments_df.withColumn("_ingested_at", current_timestamp()) \
                               .withColumn("_source_file", lit("departments_file"))

# COMMAND ----------

# MAGIC %md
# MAGIC # STEP 6 — CREATE BRONZE DELTA TABLES

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS bronze;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6.2 — Write Employees Table

# COMMAND ----------

# STEP 6 - WRITE BRONZE TABLES
employees_df.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("bronze.employees")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Creating fresh delta schema for not conflictiing 

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS bronze.salaries;

# COMMAND ----------

salaries_df.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("bronze.salaries")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6.3 — Write Salaries Table

# COMMAND ----------

salaries_df.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("bronze.salaries")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6.4 — Write Departments Table

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS bronze.departments;

# COMMAND ----------

departments_df.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("bronze.departments")

# COMMAND ----------

# MAGIC %md
# MAGIC ## STEP 6.5 — VERIFY TABLES

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM bronze.employees;
# MAGIC SELECT * FROM bronze.salaries;
# MAGIC SELECT * FROM bronze.departments;

# COMMAND ----------

# MAGIC %md
# MAGIC # STEP 7 — DELTA FEATURES

# COMMAND ----------

# MAGIC %md
# MAGIC ## STEP 7.1 — ADD CONSTRAINT

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE bronze.employees DROP CONSTRAINT valid_employment_type;

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE bronze.employees
# MAGIC ADD CONSTRAINT valid_employment_type
# MAGIC CHECK (employment_type IN ('full_time','part_time','contract'));

# COMMAND ----------

# MAGIC %md
# MAGIC ## STEP 7.2 — TEST CONSTRAINT ---> This should show  violation by row with values

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO bronze.employees
# MAGIC VALUES ('999', 'Test User', 'test@email.com', 'D1', 'Intern', '2024-01-01', 'invalid_type', 'M1', current_timestamp(), 'test.csv');

# COMMAND ----------

# MAGIC %md
# MAGIC ## STEP 7.3 — CHECK TABLE HISTORY (DELTA LOG)

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY bronze.employees;

# COMMAND ----------

# MAGIC %md
# MAGIC ## STEP 7.4 — TIME TRAVEL

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM bronze.employees VERSION AS OF 0;

# COMMAND ----------

# MAGIC %md
# MAGIC # STEP 8 — AUTO LOADER

# COMMAND ----------

# MAGIC %md
# MAGIC ## STEP 8.1 — CREATE STREAMING DATAFRAME

# COMMAND ----------

employee_updates_df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("cloudFiles.schemaLocation", "/tmp/schema/employees_updates")  # this is impo
    .load("/FileStore/tables/hr/raw/")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## STEP 8.2 — WRITE STREAM TO DELTA TABLE

# COMMAND ----------

(employee_updates_df.writeStream
 .format("delta")
 .option("checkpointLocation", "/tmp/checkpoints/employees_updates")
 .outputMode("append")
 .toTable("bronze.employees_updates"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## STEP 8.3 — VERIFY STREAMING TABLE

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM bronze.employees_updates;

# COMMAND ----------

# MAGIC %md
# MAGIC # STEP 9 — SILVER LAYER (Transformations)

# COMMAND ----------

# MAGIC %md
# MAGIC ## STEP 9.1 — READ BRONZE TABLES

# COMMAND ----------

employees = spark.table("bronze.employees")
salaries = spark.table("bronze.salaries")
departments = spark.table("bronze.departments")

display(employees)

# COMMAND ----------

# MAGIC %md
# MAGIC ## STEP 9.2 — CLEAN EMPLOYEES DATA

# COMMAND ----------

from pyspark.sql.functions import col, datediff, current_date

employees_clean = employees.withColumn(
    "hire_date", col("hire_date").cast("date")
).withColumn(
    "tenure_years", datediff(current_date(), col("hire_date")) / 365
)

display(employees_clean)

# COMMAND ----------

# MAGIC %md
# MAGIC ## STEP 9.3 — GET LATEST SALARY

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import row_number

window_spec = Window.partitionBy("employee_id").orderBy(col("effective_date").desc())

latest_salary = salaries.withColumn(
    "rank", row_number().over(window_spec)
).filter("rank = 1")

display(latest_salary)

# COMMAND ----------

# MAGIC %md
# MAGIC ## TOTAL COMPENSATION

# COMMAND ----------

from pyspark.sql.functions import col

salary_enriched = latest_salary.withColumn(
    "total_monthly_compensation",
    col("base_salary") + (col("base_salary") * col("bonus_pct"))
)

display(salary_enriched)

# COMMAND ----------

# MAGIC %md
# MAGIC ## STEP 9.5 — JOIN ALL TABLES

# COMMAND ----------

final_df = employees_clean.join(
    salary_enriched, "employee_id", "left"
).join(
    departments, "department_id", "left"
)

display(final_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## STEP 9.6 — WRITE SILVER TABLE

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS silver.employees_enriched;

# COMMAND ----------

final_df_cleaned.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("silver.employees_enriched")

# COMMAND ----------

# MAGIC %md
# MAGIC ## STEP 9.7 — VERIFY

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM silver.employees_enriched;