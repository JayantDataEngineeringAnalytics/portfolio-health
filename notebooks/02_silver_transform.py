# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Transformation — Healthcare Patient Records
# MAGIC
# MAGIC Cleans raw Bronze data and derives business columns for analysis.
# MAGIC
# MAGIC **Source:** `portfolio_health.bronze.patients_raw`
# MAGIC **Target:** `portfolio_health.silver.patients_clean`
# MAGIC
# MAGIC **Derived columns:**
# MAGIC - `los_days` — Length of Stay in days (Discharge - Admission)
# MAGIC - `age_band` — Under 20 / 20s / 30s / 40s / 50s / 60s / 70s+
# MAGIC - `los_band` — 1-3d / 4-7d / 8-14d / 15-21d / 22+d
# MAGIC - `billing_band` — Low / Mid / High / Top (within medical condition)
# MAGIC - `billing_percentile` — Income rank 0–100 across all patients
# MAGIC - `abnormal_result_flag` — Boolean (Test Results = 'Abnormal')
# MAGIC - `admission_year` — Year extracted from admission date
# MAGIC - `admission_month` — Month number (1–12)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration

# COMMAND ----------

spark.sql("USE CATALOG portfolio_health")
SOURCE_TABLE = "portfolio_health.bronze.patients_raw"
TARGET_TABLE = "portfolio_health.silver.patients_clean"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Load and standardise columns

# COMMAND ----------

# DBTITLE 1,Load Bronze and rename columns
from pyspark.sql import functions as F
from pyspark.sql.window import Window

df = spark.table(SOURCE_TABLE)

# Standardise column names (strip spaces, lowercase, replace spaces with _)
rename_map = {
    "Name": "patient_name",
    "Age": "age",
    "Gender": "gender",
    "Blood Type": "blood_type",
    "Medical Condition": "medical_condition",
    "Date of Admission": "admission_date",
    "Doctor": "doctor",
    "Hospital": "hospital",
    "Insurance Provider": "insurance_provider",
    "Billing Amount": "billing_amount",
    "Room Number": "room_number",
    "Admission Type": "admission_type",
    "Discharge Date": "discharge_date",
    "Medication": "medication",
    "Test Results": "test_results",
}

for old_name, new_name in rename_map.items():
    df = df.withColumnRenamed(old_name, new_name)

print(f"Columns after rename: {df.columns}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Parse dates and derive LOS

# COMMAND ----------

# DBTITLE 1,Parse dates and compute Length of Stay
df = df.withColumn("admission_date",  F.to_date(F.col("admission_date"))) \
       .withColumn("discharge_date",  F.to_date(F.col("discharge_date"))) \
       .withColumn("los_days",        F.datediff(F.col("discharge_date"), F.col("admission_date"))) \
       .withColumn("admission_year",  F.year(F.col("admission_date"))) \
       .withColumn("admission_month", F.month(F.col("admission_date")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Derive band columns

# COMMAND ----------

# DBTITLE 1,Age band
df = df.withColumn("age_band",
    F.when(F.col("age") < 20, "Under 20")
     .when(F.col("age") < 30, "20s")
     .when(F.col("age") < 40, "30s")
     .when(F.col("age") < 50, "40s")
     .when(F.col("age") < 60, "50s")
     .when(F.col("age") < 70, "60s")
     .otherwise("70s+")
)

# COMMAND ----------

# DBTITLE 1,LOS band
df = df.withColumn("los_band",
    F.when(F.col("los_days") <= 3,  "1-3d")
     .when(F.col("los_days") <= 7,  "4-7d")
     .when(F.col("los_days") <= 14, "8-14d")
     .when(F.col("los_days") <= 21, "15-21d")
     .otherwise("22+d")
)

# COMMAND ----------

# DBTITLE 1,Billing percentile and band (within medical condition)
w_pct = Window.orderBy("billing_amount")
df = df.withColumn("billing_percentile",
    F.percent_rank().over(w_pct) * 100
)

w_cond = Window.partitionBy("medical_condition").orderBy("billing_amount")
df = df.withColumn("_billing_rank_pct",
    F.percent_rank().over(w_cond) * 100
)

df = df.withColumn("billing_band",
    F.when(F.col("_billing_rank_pct") < 25,  "Low")
     .when(F.col("_billing_rank_pct") < 50,  "Mid")
     .when(F.col("_billing_rank_pct") < 75,  "High")
     .otherwise("Top")
).drop("_billing_rank_pct")

# COMMAND ----------

# DBTITLE 1,Abnormal result flag
df = df.withColumn("abnormal_result_flag",
    F.when(F.upper(F.col("test_results")) == "ABNORMAL", True).otherwise(False)
)

# COMMAND ----------

# DBTITLE 1,Standardise categorical columns
df = df.withColumn("gender",         F.initcap(F.trim(F.col("gender")))) \
       .withColumn("admission_type",  F.initcap(F.trim(F.col("admission_type")))) \
       .withColumn("test_results",    F.initcap(F.trim(F.col("test_results")))) \
       .withColumn("medication",      F.initcap(F.trim(F.col("medication")))) \
       .withColumn("insurance_provider", F.initcap(F.trim(F.col("insurance_provider"))))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Write Silver table

# COMMAND ----------

# DBTITLE 1,Drop audit columns and write
df_silver = df.drop("_ingested_at", "_source_file", "_pipeline_version")

(
    df_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE)
)

count = spark.table(TARGET_TABLE).count()
print(f"✓ {TARGET_TABLE} written — {count:,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Validate

# COMMAND ----------

# DBTITLE 1,LOS distribution check
spark.table(TARGET_TABLE).groupBy("los_band").count().orderBy("count", ascending=False).display()

# COMMAND ----------

# DBTITLE 1,Billing band distribution
spark.table(TARGET_TABLE).groupBy("billing_band").count().orderBy("billing_band").display()

# COMMAND ----------

# DBTITLE 1,Abnormal flag rate
spark.table(TARGET_TABLE).groupBy("abnormal_result_flag").count().display()
print("✓ Silver transformation complete")
