# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze Ingestion — Healthcare Patient Records
# MAGIC
# MAGIC Reads raw CSV from the Unity Catalog volume and writes a Delta table with audit columns.
# MAGIC
# MAGIC **Source:** `/Volumes/portfolio_health/landing_zone/raw_files/healthcare_dataset.csv`
# MAGIC **Target:** `portfolio_health.bronze.patients_raw`

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration

# COMMAND ----------

# DBTITLE 1,Set catalog and schema
spark.sql("USE CATALOG portfolio_health")
spark.sql("USE SCHEMA bronze")

SOURCE_PATH = "/Volumes/portfolio_health/landing_zone/raw_files/healthcare_dataset.csv"
TARGET_TABLE = "portfolio_health.bronze.patients_raw"

print(f"Source : {SOURCE_PATH}")
print(f"Target : {TARGET_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Read raw CSV

# COMMAND ----------

# DBTITLE 1,Read CSV with inferred schema
from pyspark.sql import functions as F
from pyspark.sql.types import *

df_raw = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .option("multiLine", "true")
    .option("escape", '"')
    .csv(SOURCE_PATH)
)

print(f"Rows: {df_raw.count():,}")
print(f"Columns: {len(df_raw.columns)}")
df_raw.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Add audit columns

# COMMAND ----------

# DBTITLE 1,Attach ingestion metadata
from datetime import datetime

df_bronze = df_raw.withColumn("_ingested_at", F.current_timestamp()) \
                  .withColumn("_source_file", F.lit(SOURCE_PATH)) \
                  .withColumn("_pipeline_version", F.lit("1.0"))

print(f"Final column count: {len(df_bronze.columns)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Write Delta table

# COMMAND ----------

# DBTITLE 1,Write Bronze Delta (overwrite)
(
    df_bronze.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE)
)

count = spark.table(TARGET_TABLE).count()
print(f"✓ {TARGET_TABLE} written — {count:,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Validate

# COMMAND ----------

# DBTITLE 1,Preview sample rows
spark.table(TARGET_TABLE).limit(5).display()

# COMMAND ----------

# DBTITLE 1,Null check on key columns
from pyspark.sql.functions import col, sum as spark_sum, when

key_cols = ["Name", "Age", "Gender", "Blood Type", "Medical Condition",
            "Date of Admission", "Discharge Date", "Billing Amount",
            "Insurance Provider", "Admission Type", "Medication",
            "Test Results", "Doctor", "Hospital", "Room Number"]

null_counts = df_bronze.select(
    [spark_sum(when(col(c).isNull(), 1).otherwise(0)).alias(c) for c in key_cols]
)
null_counts.display()
print("✓ Bronze ingestion complete")
