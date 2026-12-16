# Databricks notebook source
# MAGIC %md
# MAGIC dbutils.fs.ls("/Volumes/databricks_caresync/landing/landing_volume/neon_postgres/hospitals/2026-12-08_05:19:10/")

# COMMAND ----------

# MAGIC %md
# MAGIC # reading the parquet file
# MAGIC
# MAGIC df=spark.read.format("parquet").load("/Volumes/databricks_caresync/landing/landing_volume/neon_postgres/hospitals/2026-12-08_05:19:10/")
# MAGIC display(df)
# MAGIC

# COMMAND ----------

# Create widgets
dbutils.widgets.text("source_system", "" )
dbutils.widgets.text("table_name", "")
dbutils.widgets.text("landing_timestamp", "")
dbutils.widgets.text("source_file_format", "")

# Get widget values into variables
source_system = dbutils.widgets.get("source_system")
table_name = dbutils.widgets.get("table_name")
landing_timestamp = dbutils.widgets.get("landing_timestamp")
source_file_format = dbutils.widgets.get("source_file_format")

print(f"source_system: {source_system}")
print(f"table_name: {table_name}")
print(f"landing_timestamp: {landing_timestamp}")
print(f"source_file_format: {source_file_format}")

# COMMAND ----------

# reading the file with widgets based on source_file_format

base_path = "/Volumes/databricks_caresync/landing/landing_volume"
file_path = f"{base_path}/{source_system}/{table_name}/{landing_timestamp}/"

def path_exists(path):
    try:
        dbutils.fs.ls(path)
        return True
    except Exception:
        return False

# Check each folder level (source_system -> table_name -> landing_timestamp)
folders_to_check = [
    f"{base_path}/{source_system}/",
    f"{base_path}/{source_system}/{table_name}/",
    file_path,
]
missing_path = next((p for p in folders_to_check if not path_exists(p)), None)

if missing_path is not None:
    print("No new files received")
    print(f"Missing path: {missing_path}")
    dbutils.notebook.exit("No new files received")  # exits successfully, outside try/except

if source_file_format == "csv":
    landing_df = spark.read.format("csv").option("header", True).option("inferSchema", True).load(file_path)
else:
    landing_df = spark.read.format("parquet").load(file_path)

display(landing_df)


# COMMAND ----------

from pyspark.sql import functions as f

updated_df = landing_df.withColumn("landing_timestamp", f.lit(landing_timestamp)) \
                       .withColumn("insert_timestamp", f.current_timestamp())

display(updated_df)

# COMMAND ----------

updated_df.write.mode("append").saveAsTable(f"databricks_caresync.bronze.{table_name}")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from databricks_caresync.bronze.hospitals;