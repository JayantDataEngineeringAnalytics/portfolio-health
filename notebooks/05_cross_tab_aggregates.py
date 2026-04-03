# Databricks notebook source
# MAGIC %md
# MAGIC # Cross-Tab Aggregates — Healthcare Patient Analytics
# MAGIC
# MAGIC Pre-computes cross-dimensional aggregates for HTML report interactivity.
# MAGIC Enables client-side filtering without any live database calls.
# MAGIC
# MAGIC **Source:** `portfolio_health.gold.readmission_risk_scores` + `portfolio_health.silver.patients_clean`
# MAGIC **Targets:**
# MAGIC - `portfolio_health.gold.xtab_condition_risk` — condition × risk band matrix
# MAGIC - `portfolio_health.gold.xtab_insurance_los` — insurance × LOS band matrix
# MAGIC - `portfolio_health.gold.xtab_admtype_condition` — admission type × condition matrix

# COMMAND ----------

spark.sql("USE CATALOG portfolio_health")
from pyspark.sql import functions as F

df_silver = spark.table("portfolio_health.silver.patients_clean")
df_risk   = spark.table("portfolio_health.gold.readmission_risk_scores")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. xtab_condition_risk

# COMMAND ----------

# DBTITLE 1,Medical condition × risk band
xtab_cr = df_risk.groupBy("medical_condition", "risk_band").agg(
    F.count("*").alias("patients"),
    F.round(F.avg("readmission_risk_score"), 1).alias("avg_score"),
    F.round(F.avg("billing_amount"), 2).alias("avg_billing"),
)

(
    xtab_cr.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("portfolio_health.gold.xtab_condition_risk")
)
print(f"✓ xtab_condition_risk — {xtab_cr.count()} rows")
xtab_cr.orderBy("medical_condition","risk_band").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. xtab_insurance_los

# COMMAND ----------

# DBTITLE 1,Insurance provider × LOS band
xtab_il = df_silver.groupBy("insurance_provider", "los_band").agg(
    F.count("*").alias("admissions"),
    F.round(F.avg("billing_amount"), 2).alias("avg_billing"),
    F.round(F.avg("los_days"), 1).alias("avg_los"),
)

(
    xtab_il.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("portfolio_health.gold.xtab_insurance_los")
)
print(f"✓ xtab_insurance_los — {xtab_il.count()} rows")
xtab_il.orderBy("insurance_provider","los_band").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. xtab_admtype_condition

# COMMAND ----------

# DBTITLE 1,Admission type × medical condition
xtab_ac = df_silver.groupBy("admission_type", "medical_condition").agg(
    F.count("*").alias("admissions"),
    F.round(F.avg("billing_amount"), 2).alias("avg_billing"),
    F.round(F.avg("los_days"), 1).alias("avg_los"),
    F.round(F.avg(F.when(F.col("abnormal_result_flag"), 1).otherwise(0)) * 100, 1).alias("abnormal_rate"),
)

(
    xtab_ac.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("portfolio_health.gold.xtab_admtype_condition")
)
print(f"✓ xtab_admtype_condition — {xtab_ac.count()} rows")
xtab_ac.orderBy("admission_type","medical_condition").display()

# COMMAND ----------

# DBTITLE 1,Summary
print("=" * 50)
print("CROSS-TAB AGGREGATES COMPLETE")
print("=" * 50)
for t in ["xtab_condition_risk","xtab_insurance_los","xtab_admtype_condition"]:
    n = spark.table(f"portfolio_health.gold.{t}").count()
    print(f"  portfolio_health.gold.{t}: {n:,} rows")
print()
print("All cross-tab tables ready for HTML report embedding.")
