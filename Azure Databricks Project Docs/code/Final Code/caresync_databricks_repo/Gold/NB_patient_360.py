# Databricks notebook source
# MAGIC %md
# MAGIC # NB_patient_360
# MAGIC
# MAGIC Builds `gold.patient_360` (one row per patient) from silver patients, hospitals, insurance_providers and aggregated lab_results, per the STTM `sttm_silver_to_gold.xlsx`. Load type: FULL rebuild (CREATE OR REPLACE TABLE ... AS SELECT).

# COMMAND ----------

# DBTITLE 1,Parameters and table names
# <catalog> placeholder from the STTM - can be overridden from a job task parameter
dbutils.widgets.text("catalog", "databricks_caresync")
catalog = dbutils.widgets.get("catalog")

patients_table = f"{catalog}.silver.patients"
hospitals_table = f"{catalog}.silver.hospitals"
insurance_table = f"{catalog}.silver.insurance_providers"
lab_results_table = f"{catalog}.silver.lab_results"
target_table = f"{catalog}.gold.patient_360"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.gold")
print(f"target_table: {target_table}")

# COMMAND ----------

# DBTITLE 1,Build gold.patient_360 (FULL load)
# Driving table: patients. All joins are LEFT JOINs so no patient is dropped.
spark.sql(f"""
CREATE OR REPLACE TABLE {target_table}
COMMENT 'Gold: one row per patient with hospital, insurance and lab test summary'
AS
WITH lab_agg AS (
  SELECT
    patient_id,
    COUNT(*)                              AS total_tests,
    COUNT_IF(result_status = 'Abnormal')  AS abnormal_test_count,
    COUNT_IF(result_status = 'Critical')  AS critical_test_count,
    MAX(CAST(test_date AS DATE))          AS last_test_date
  FROM {lab_results_table}
  GROUP BY patient_id
)
SELECT
  CAST(p.patient_id AS INT)                                         AS patient_id,
  p.first_name,
  p.last_name,
  CAST(p.date_of_birth AS DATE)                                     AS date_of_birth,
  CAST(FLOOR(datediff(current_date(), p.date_of_birth) / 365.25) AS INT) AS age,
  p.gender,
  p.city,
  p.state,
  CAST(p.registered_hospital_id AS INT)                             AS hospital_id,
  h.hospital_name,
  CAST(p.insurance_provider_id AS INT)                              AS insurance_provider_id,
  ip.provider_name                                                  AS insurance_provider_name,
  CAST(COALESCE(l.total_tests, 0) AS INT)                           AS total_tests,
  CAST(COALESCE(l.abnormal_test_count, 0) AS INT)                   AS abnormal_test_count,
  CAST(COALESCE(l.critical_test_count, 0) AS INT)                   AS critical_test_count,
  l.last_test_date
FROM {patients_table} p
LEFT JOIN {hospitals_table} h
  ON p.registered_hospital_id = h.hospital_id
LEFT JOIN {insurance_table} ip
  ON p.insurance_provider_id = ip.insurance_provider_id
LEFT JOIN lab_agg l
  ON p.patient_id = l.patient_id
""")
print(f"{target_table} rebuilt")

# COMMAND ----------

# DBTITLE 1,Return record count
record_count = spark.table(target_table).count()
dbutils.notebook.exit(str(record_count))