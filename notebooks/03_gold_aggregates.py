# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Aggregates — Healthcare Patient Analytics
# MAGIC
# MAGIC Builds 8 reporting-ready aggregate tables from `silver.patients_clean`.
# MAGIC All tables land in `portfolio_health.gold`.
# MAGIC
# MAGIC **Tables created:**
# MAGIC 1. `fact_patients` — one row per patient admission (pass-through)
# MAGIC 2. `agg_kpi_summary` — single-row headline KPIs
# MAGIC 3. `agg_by_condition` — billing & LOS by medical condition
# MAGIC 4. `agg_by_los_band` — admission volumes by LOS band
# MAGIC 5. `agg_by_insurance` — billing by insurance provider
# MAGIC 6. `agg_by_admission_type` — Emergency / Elective / Urgent breakdown
# MAGIC 7. `agg_by_medication` — top medications and outcomes
# MAGIC 8. `agg_by_age_band` — patient distribution by age group
# MAGIC 9. `agg_billing_benchmarks` — billing stats per condition

# COMMAND ----------

spark.sql("USE CATALOG portfolio_health")
from pyspark.sql import functions as F

SOURCE = "portfolio_health.silver.patients_clean"
df = spark.table(SOURCE)
print(f"Loaded {df.count():,} rows from silver")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. fact_patients (pass-through)

# COMMAND ----------

# DBTITLE 1,Write fact_patients
(
    df.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("portfolio_health.gold.fact_patients")
)
print("✓ gold.fact_patients")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. agg_kpi_summary

# COMMAND ----------

# DBTITLE 1,Headline KPIs
kpi = df.agg(
    F.count("*").alias("total_admissions"),
    F.round(F.avg("billing_amount"), 2).alias("avg_billing_amount"),
    F.round(F.sum("billing_amount"), 2).alias("total_billing"),
    F.round(F.avg("los_days"), 1).alias("avg_los_days"),
    F.round(F.avg(F.when(F.col("abnormal_result_flag"), 1).otherwise(0)) * 100, 1).alias("abnormal_result_rate"),
    F.countDistinct("medical_condition").alias("conditions"),
    F.countDistinct("insurance_provider").alias("insurance_providers"),
    F.countDistinct("hospital").alias("hospitals"),
    F.countDistinct("medication").alias("medications"),
)

(
    kpi.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("portfolio_health.gold.agg_kpi_summary")
)
spark.table("portfolio_health.gold.agg_kpi_summary").display()
print("✓ gold.agg_kpi_summary")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. agg_by_condition

# COMMAND ----------

# DBTITLE 1,Billing & LOS by medical condition
agg_cond = df.groupBy("medical_condition").agg(
    F.count("*").alias("admissions"),
    F.round(F.avg("billing_amount"), 2).alias("avg_billing"),
    F.round(F.min("billing_amount"), 2).alias("min_billing"),
    F.round(F.max("billing_amount"), 2).alias("max_billing"),
    F.round(F.avg("los_days"), 1).alias("avg_los"),
    F.round(F.avg(F.when(F.col("abnormal_result_flag"), 1).otherwise(0)) * 100, 1).alias("abnormal_rate"),
)

(
    agg_cond.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("portfolio_health.gold.agg_by_condition")
)
spark.table("portfolio_health.gold.agg_by_condition").orderBy("avg_billing", ascending=False).display()
print("✓ gold.agg_by_condition")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. agg_by_los_band

# COMMAND ----------

# DBTITLE 1,Admission volumes by LOS band
los_order = F.when(F.col("los_band") == "1-3d", 1) \
             .when(F.col("los_band") == "4-7d", 2) \
             .when(F.col("los_band") == "8-14d", 3) \
             .when(F.col("los_band") == "15-21d", 4) \
             .otherwise(5)

agg_los = df.groupBy("los_band").agg(
    F.count("*").alias("admissions"),
    F.round(F.avg("billing_amount"), 2).alias("avg_billing"),
    F.round(F.avg("los_days"), 1).alias("avg_los"),
    F.round(F.avg(F.when(F.col("abnormal_result_flag"), 1).otherwise(0)) * 100, 1).alias("abnormal_rate"),
).withColumn("sort_order", los_order)

(
    agg_los.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("portfolio_health.gold.agg_by_los_band")
)
spark.table("portfolio_health.gold.agg_by_los_band").orderBy("sort_order").display()
print("✓ gold.agg_by_los_band")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. agg_by_insurance

# COMMAND ----------

# DBTITLE 1,Billing by insurance provider
agg_ins = df.groupBy("insurance_provider").agg(
    F.count("*").alias("admissions"),
    F.round(F.avg("billing_amount"), 2).alias("avg_billing"),
    F.round(F.sum("billing_amount"), 2).alias("total_billing"),
    F.round(F.avg("los_days"), 1).alias("avg_los"),
    F.round(F.avg(F.when(F.col("abnormal_result_flag"), 1).otherwise(0)) * 100, 1).alias("abnormal_rate"),
)

(
    agg_ins.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("portfolio_health.gold.agg_by_insurance")
)
spark.table("portfolio_health.gold.agg_by_insurance").orderBy("avg_billing", ascending=False).display()
print("✓ gold.agg_by_insurance")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. agg_by_admission_type

# COMMAND ----------

# DBTITLE 1,Emergency / Elective / Urgent breakdown
agg_adm = df.groupBy("admission_type").agg(
    F.count("*").alias("admissions"),
    F.round(F.avg("billing_amount"), 2).alias("avg_billing"),
    F.round(F.avg("los_days"), 1).alias("avg_los"),
    F.round(F.avg(F.when(F.col("abnormal_result_flag"), 1).otherwise(0)) * 100, 1).alias("abnormal_rate"),
)

(
    agg_adm.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("portfolio_health.gold.agg_by_admission_type")
)
spark.table("portfolio_health.gold.agg_by_admission_type").display()
print("✓ gold.agg_by_admission_type")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. agg_by_medication

# COMMAND ----------

# DBTITLE 1,Top medications and outcomes
agg_med = df.groupBy("medication").agg(
    F.count("*").alias("prescriptions"),
    F.round(F.avg("billing_amount"), 2).alias("avg_billing"),
    F.round(F.avg("los_days"), 1).alias("avg_los"),
    F.round(F.avg(F.when(F.col("abnormal_result_flag"), 1).otherwise(0)) * 100, 1).alias("abnormal_rate"),
)

(
    agg_med.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("portfolio_health.gold.agg_by_medication")
)
spark.table("portfolio_health.gold.agg_by_medication").orderBy("prescriptions", ascending=False).display()
print("✓ gold.agg_by_medication")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. agg_by_age_band

# COMMAND ----------

# DBTITLE 1,Patient distribution by age group
age_order = F.when(F.col("age_band") == "Under 20", 1) \
             .when(F.col("age_band") == "20s", 2) \
             .when(F.col("age_band") == "30s", 3) \
             .when(F.col("age_band") == "40s", 4) \
             .when(F.col("age_band") == "50s", 5) \
             .when(F.col("age_band") == "60s", 6) \
             .otherwise(7)

agg_age = df.groupBy("age_band").agg(
    F.count("*").alias("admissions"),
    F.round(F.avg("age"), 1).alias("avg_age"),
    F.round(F.avg("billing_amount"), 2).alias("avg_billing"),
    F.round(F.avg("los_days"), 1).alias("avg_los"),
    F.round(F.avg(F.when(F.col("abnormal_result_flag"), 1).otherwise(0)) * 100, 1).alias("abnormal_rate"),
).withColumn("sort_order", age_order)

(
    agg_age.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("portfolio_health.gold.agg_by_age_band")
)
spark.table("portfolio_health.gold.agg_by_age_band").orderBy("sort_order").display()
print("✓ gold.agg_by_age_band")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. agg_billing_benchmarks

# COMMAND ----------

# DBTITLE 1,Billing stats per condition
from pyspark.sql.functions import percentile_approx

agg_bench = df.groupBy("medical_condition").agg(
    F.count("*").alias("admissions"),
    F.round(F.min("billing_amount"), 2).alias("min_billing"),
    F.round(F.avg("billing_amount"), 2).alias("avg_billing"),
    F.round(percentile_approx("billing_amount", 0.5), 2).alias("median_billing"),
    F.round(F.max("billing_amount"), 2).alias("max_billing"),
)

(
    agg_bench.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("portfolio_health.gold.agg_billing_benchmarks")
)
spark.table("portfolio_health.gold.agg_billing_benchmarks").orderBy("avg_billing", ascending=False).display()
print("✓ gold.agg_billing_benchmarks")

# COMMAND ----------

# DBTITLE 1,Summary
print("=" * 50)
print("GOLD AGGREGATES COMPLETE")
print("=" * 50)
for t in ["fact_patients","agg_kpi_summary","agg_by_condition","agg_by_los_band",
          "agg_by_insurance","agg_by_admission_type","agg_by_medication",
          "agg_by_age_band","agg_billing_benchmarks"]:
    n = spark.table(f"portfolio_health.gold.{t}").count()
    print(f"  portfolio_health.gold.{t}: {n:,} rows")
