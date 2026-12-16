# Databricks notebook source
# Parameters (widgets) - values can be passed from a job task or set in the notebook UI
dbutils.widgets.text("landing_timestamp", "")
dbutils.widgets.text("table_name", "")
dbutils.widgets.text("merge_keys", "")
dbutils.widgets.text("load_type", "")

# Variables read from the parameters
landing_timestamp = dbutils.widgets.get("landing_timestamp")
table_name = dbutils.widgets.get("table_name")
merge_keys = dbutils.widgets.get("merge_keys")
load_type = dbutils.widgets.get("load_type")

print(f"landing_timestamp: {landing_timestamp}")
print(f"table_name: {table_name}")
print(f"merge_keys: {merge_keys}")
print(f"load_type: {load_type}")

# COMMAND ----------

# reading data
df=spark.read.table(f"databricks_caresync.bronze.{table_name}").filter(f"landing_timestamp = '{landing_timestamp}'")
display(df)

# COMMAND ----------

from pyspark.sql import functions as f

updated_df=df.withColumn("insert_timestamp", f.current_timestamp()).withColumn("update_timestamp", f.current_timestamp())
display(updated_df)

# COMMAND ----------

# DBTITLE 1,Load setup
# Target table and normalized load type
target_table = f"databricks_caresync.silver.{table_name}"
load_type = load_type.strip().upper()

print(f"target_table: {target_table}")
print(f"load_type: {load_type}")

# COMMAND ----------

# DBTITLE 1,Full load function
def full_load(df, target_table):
    """Replace all data in the target table."""
    print("=" * 60)
    print(f"[FULL] Starting full load into {target_table}")
    print(f"[FULL] Source columns: {df.columns}")
    print(f"[FULL] Source row count: {df.count()}")
    print("[FULL] Equivalent query:")
    print(f"    CREATE OR REPLACE TABLE {target_table} AS SELECT * FROM source")

    df.write.mode("overwrite").saveAsTable(target_table)

    print(f"[FULL] Target row count after load: {spark.table(target_table).count()}")
    print("[FULL] Full load finished")
    print("=" * 60)

# COMMAND ----------

# DBTITLE 1,Append load function
def append_load(df, target_table):
    """Add incoming records to the target table."""
    print("=" * 60)
    print(f"[APPEND] Starting append load into {target_table}")
    print(f"[APPEND] Source columns: {df.columns}")

    table_exists = spark.catalog.tableExists(target_table)
    before_count = spark.table(target_table).count() if table_exists else 0
    print(f"[APPEND] Target table exists: {table_exists}")
    print(f"[APPEND] Target row count before load: {before_count}")
    print(f"[APPEND] Source row count: {df.count()}")
    print("[APPEND] Equivalent query:")
    print(f"    INSERT INTO {target_table} SELECT * FROM source")

    df.write.mode("append").saveAsTable(target_table)

    after_count = spark.table(target_table).count()
    print(f"[APPEND] Target row count after load: {after_count}")
    print(f"[APPEND] Rows added: {after_count - before_count}")
    print("[APPEND] Append load finished")
    print("=" * 60)

# COMMAND ----------

# DBTITLE 1,Merge load function
from delta.tables import DeltaTable

def merge_load(df, target_table, merge_keys):
    """Update existing records and insert new ones, matched on merge_keys."""
    print("=" * 60)
    print(f"[MERGE] Starting merge load into {target_table}")
    print(f"[MERGE] Raw merge_keys parameter: '{merge_keys}'")

    keys = [k.strip() for k in merge_keys.split(",") if k.strip()]
    print(f"[MERGE] Parsed merge keys: {keys}")
    if not keys:
        raise ValueError("merge_keys must be provided for MERGE load")

    # First run: create the target table from the source
    table_exists = spark.catalog.tableExists(target_table)
    print(f"[MERGE] Target table exists: {table_exists}")
    if not table_exists:
        print("[MERGE] Target table not found, falling back to full load to create it")
        full_load(df, target_table)
        return

    # One row per key, so MERGE does not fail on duplicate matches
    source_count = df.count()
    source_df = df.dropDuplicates(keys)
    dedup_count = source_df.count()
    print(f"[MERGE] Source row count: {source_count}")
    print(f"[MERGE] Source row count after removing duplicate keys: {dedup_count}")
    print(f"[MERGE] Duplicate rows dropped: {source_count - dedup_count}")

    before_count = spark.table(target_table).count()
    print(f"[MERGE] Target row count before merge: {before_count}")

    merge_condition = " AND ".join([f"t.`{k}` = s.`{k}`" for k in keys])
    print(f"[MERGE] Merge condition: {merge_condition}")

    # Keep the original insert_timestamp on updates
    update_cols = {f"`{c}`": f"s.`{c}`" for c in source_df.columns if c != "insert_timestamp"}
    insert_cols = {f"`{c}`": f"s.`{c}`" for c in source_df.columns}
    print(f"[MERGE] Columns updated on match ({len(update_cols)}): {list(update_cols.keys())}")
    print(f"[MERGE] Columns inserted on no match ({len(insert_cols)}): {list(insert_cols.keys())}")

    # Print the equivalent MERGE SQL being executed
    update_sql = ",\n        ".join([f"t.{k} = {v}" for k, v in update_cols.items()])
    insert_col_sql = ", ".join(insert_cols.keys())
    insert_val_sql = ", ".join(insert_cols.values())
    merge_sql = (
        f"MERGE INTO {target_table} AS t\n"
        f"USING source AS s\n"
        f"ON {merge_condition}\n"
        f"WHEN MATCHED THEN UPDATE SET\n        {update_sql}\n"
        f"WHEN NOT MATCHED THEN INSERT ({insert_col_sql})\n"
        f"VALUES ({insert_val_sql})"
    )
    print("[MERGE] Equivalent query:")
    print(merge_sql)

    print("[MERGE] Executing merge...")
    (DeltaTable.forName(spark, target_table).alias("t")
        .merge(source_df.alias("s"), merge_condition)
        .whenMatchedUpdate(set=update_cols)
        .whenNotMatchedInsert(values=insert_cols)
        .execute())

    # Read merge results from the Delta table history
    metrics = DeltaTable.forName(spark, target_table).history(1).select("operationMetrics").collect()[0][0]
    print(f"[MERGE] Rows updated:  {metrics.get('numTargetRowsUpdated')}")
    print(f"[MERGE] Rows inserted: {metrics.get('numTargetRowsInserted')}")
    print(f"[MERGE] Target row count after merge: {spark.table(target_table).count()}")
    print("[MERGE] Merge load finished")
    print("=" * 60)

# COMMAND ----------

# DBTITLE 1,Run load based on load_type
print(f"Selected load_type: {load_type}")
print(f"Target table: {target_table}")

if load_type == "FULL":
    full_load(updated_df, target_table)
elif load_type == "APPEND":
    append_load(updated_df, target_table)
elif load_type == "MERGE":
    merge_load(updated_df, target_table, merge_keys)
else:
    raise ValueError(f"Unsupported load_type '{load_type}'. Use FULL, APPEND or MERGE")

print(f"{load_type} load completed for {target_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC select * from databricks_caresync.silver.hospitals

# COMMAND ----------

record_count = updated_df.count()
dbutils.notebook.exit(str(record_count))