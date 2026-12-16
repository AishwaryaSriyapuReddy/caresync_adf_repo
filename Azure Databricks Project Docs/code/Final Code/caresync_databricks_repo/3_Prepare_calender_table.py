# Databricks notebook source
# MAGIC %md
# MAGIC # Prepare Calendar Table
# MAGIC
# MAGIC Builds the standard date dimension `databricks_caresync.silver.calender` covering 1940-01-01 to 2030-12-31, with date key, year, quarter, month, week, day and flag attributes.

# COMMAND ----------

# DBTITLE 1,Create calendar table
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE databricks_caresync.silver.calender
# MAGIC COMMENT 'Standard calendar (date dimension) from 1940-01-01 to 2030-12-31'
# MAGIC AS
# MAGIC WITH dates AS (
# MAGIC   SELECT explode(sequence(DATE'1940-01-01', DATE'2030-12-31', INTERVAL 1 DAY)) AS d
# MAGIC )
# MAGIC SELECT
# MAGIC   CAST(date_format(d, 'yyyyMMdd') AS INT)                 AS date_key,
# MAGIC   d                                                       AS date,
# MAGIC   year(d)                                                 AS year,
# MAGIC   CASE WHEN month(d) <= 6 THEN 1 ELSE 2 END               AS half_year,
# MAGIC   quarter(d)                                              AS quarter,
# MAGIC   concat('Q', quarter(d))                                 AS quarter_name,
# MAGIC   concat(year(d), '-Q', quarter(d))                       AS year_quarter,
# MAGIC   month(d)                                                AS month,
# MAGIC   date_format(d, 'MMMM')                                  AS month_name,
# MAGIC   date_format(d, 'MMM')                                   AS month_short_name,
# MAGIC   date_format(d, 'yyyy-MM')                               AS year_month,
# MAGIC   weekofyear(d)                                           AS week_of_year,
# MAGIC   extract(YEAROFWEEK FROM d)                              AS iso_year,
# MAGIC   concat(extract(YEAROFWEEK FROM d), '-W', lpad(weekofyear(d), 2, '0')) AS iso_year_week,
# MAGIC   CAST(ceil(dayofmonth(d) / 7.0) AS INT)                  AS week_of_month,
# MAGIC   dayofmonth(d)                                           AS day_of_month,
# MAGIC   dayofyear(d)                                            AS day_of_year,
# MAGIC   extract(DAYOFWEEK_ISO FROM d)                           AS day_of_week,       -- 1 = Monday ... 7 = Sunday
# MAGIC   date_format(d, 'EEEE')                                  AS day_name,
# MAGIC   date_format(d, 'EEE')                                   AS day_short_name,
# MAGIC   extract(DAYOFWEEK_ISO FROM d) IN (6, 7)                 AS is_weekend,
# MAGIC   extract(DAYOFWEEK_ISO FROM d) NOT IN (6, 7)             AS is_weekday,
# MAGIC   date_sub(d, extract(DAYOFWEEK_ISO FROM d) - 1)          AS week_start_date,   -- Monday
# MAGIC   date_add(d, 7 - extract(DAYOFWEEK_ISO FROM d))          AS week_end_date,     -- Sunday
# MAGIC   trunc(d, 'MM')                                          AS month_start_date,
# MAGIC   last_day(d)                                             AS month_end_date,
# MAGIC   dayofmonth(last_day(d))                                 AS days_in_month,
# MAGIC   trunc(d, 'QUARTER')                                     AS quarter_start_date,
# MAGIC   date_sub(add_months(trunc(d, 'QUARTER'), 3), 1)         AS quarter_end_date,
# MAGIC   trunc(d, 'YEAR')                                        AS year_start_date,
# MAGIC   make_date(year(d), 12, 31)                              AS year_end_date,
# MAGIC   d = trunc(d, 'MM')                                      AS is_month_start,
# MAGIC   d = last_day(d)                                         AS is_month_end,
# MAGIC   d = trunc(d, 'QUARTER')                                 AS is_quarter_start,
# MAGIC   d = date_sub(add_months(trunc(d, 'QUARTER'), 3), 1)     AS is_quarter_end,
# MAGIC   d = trunc(d, 'YEAR')                                    AS is_year_start,
# MAGIC   d = make_date(year(d), 12, 31)                          AS is_year_end,
# MAGIC   (year(d) % 4 = 0 AND year(d) % 100 <> 0) OR year(d) % 400 = 0 AS is_leap_year
# MAGIC FROM dates
# MAGIC ORDER BY d;

# COMMAND ----------

# DBTITLE 1,Validate calendar table
# MAGIC %sql
# MAGIC SELECT
# MAGIC   count(*)                  AS total_rows,
# MAGIC   count(DISTINCT date_key)  AS distinct_date_keys,
# MAGIC   min(date)                 AS min_date,
# MAGIC   max(date)                 AS max_date
# MAGIC FROM databricks_caresync.silver.calender;

# COMMAND ----------

# DBTITLE 1,Preview calendar table
# MAGIC %sql
# MAGIC SELECT * FROM databricks_caresync.silver.calender
# MAGIC WHERE date BETWEEN DATE'2024-12-28' AND DATE'2025-01-06'
# MAGIC ORDER BY date;