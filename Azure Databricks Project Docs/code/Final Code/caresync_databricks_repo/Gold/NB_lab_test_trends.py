# Databricks notebook source
# MAGIC %md
# MAGIC # NB_lab_test_trends
# MAGIC
# MAGIC Builds `gold.lab_test_trends` (one row per test type per month) from silver lab_results, enriched with calendar month and quarter names and a month-over-month LAG trend, per the STTM `sttm_silver_to_gold.xlsx`. Load type: FULL rebuild.

# COMMAND ----------

# DBTITLE 1,Parameters and table names
# <catalog> placeholder from the STTM - can be overridden from a job task parameter
dbutils.widgets.text("catalog", "databricks_caresync")
catalog = dbutils.widgets.get("catalog")

lab_results_table = f"{catalog}.silver.lab_results"
# STTM refers to silver.calendar; the table in this workspace is named silver.calender
calendar_table = f"{catalog}.silver.calender"
target_table = f"{catalog}.gold.lab_test_trends"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.gold")
print(f"target_table: {target_table}")

# COMMAND ----------

# DBTITLE 1,Build gold.lab_test_trends (FULL load)
# Driving table: lab_results grouped by test_name, year, month. Calendar joined on the 1st of the month.
spark.sql(f"""
CREATE OR REPLACE TABLE {target_table}
COMMENT 'Gold: one row per test type per month with abnormal/critical rates and month-over-month trend'
AS
WITH monthly AS (
  SELECT
    test_name,
    year(test_date)                       AS year,
    month(test_date)                      AS month,
    COUNT(*)                              AS total_tests,
    COUNT_IF(result_status = 'Abnormal')  AS abnormal_test_count,
    COUNT_IF(result_status = 'Critical')  AS critical_test_count
  FROM {lab_results_table}
  GROUP BY test_name, year(test_date), month(test_date)
),
rates AS (
  SELECT
    *,
    CAST(ROUND(abnormal_test_count * 100.0 / NULLIF(total_tests, 0), 2) AS DECIMAL(5,2)) AS abnormal_rate_pct,
    CAST(ROUND(critical_test_count * 100.0 / NULLIF(total_tests, 0), 2) AS DECIMAL(5,2)) AS critical_rate_pct
  FROM monthly
),
with_lag AS (
  SELECT
    *,
    LAG(abnormal_rate_pct) OVER (PARTITION BY test_name ORDER BY year, month) AS prev_month_abnormal_rate_pct
  FROM rates
)
SELECT
  r.test_name,
  CAST(r.year AS INT)                      AS year,
  CAST(r.month AS INT)                     AS month,
  c.month_name,
  c.quarter_name,
  CAST(r.total_tests AS INT)               AS total_tests,
  CAST(r.abnormal_test_count AS INT)       AS abnormal_test_count,
  CAST(r.critical_test_count AS INT)       AS critical_test_count,
  r.abnormal_rate_pct,
  r.critical_rate_pct,
  CAST(r.prev_month_abnormal_rate_pct AS DECIMAL(5,2))                        AS prev_month_abnormal_rate_pct,
  CAST(r.abnormal_rate_pct - r.prev_month_abnormal_rate_pct AS DECIMAL(6,2))  AS abnormal_rate_change_pct
FROM with_lag r
LEFT JOIN {calendar_table} c
  ON c.date_key = CAST(date_format(make_date(r.year, r.month, 1), 'yyyyMMdd') AS INT)
""")
print(f"{target_table} rebuilt")

# COMMAND ----------

# DBTITLE 1,Return record count
record_count = spark.table(target_table).count()
dbutils.notebook.exit(str(record_count))