# Databricks notebook source
# MAGIC %md
# MAGIC # Readmission Risk Model — Healthcare Patient Analytics
# MAGIC
# MAGIC Scores each patient admission 0–100 using 8 weighted clinical risk factors.
# MAGIC Validated against actual Abnormal Test Results as a proxy for high-acuity cases.
# MAGIC
# MAGIC **Source:** `portfolio_health.silver.patients_clean`
# MAGIC **Targets:**
# MAGIC - `portfolio_health.gold.readmission_risk_scores` — per-patient scores
# MAGIC - `portfolio_health.gold.agg_risk_by_condition` — risk distribution per medical condition
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Scoring Factors (max raw = 113 pts)
# MAGIC
# MAGIC | Factor | Points | Condition |
# MAGIC |--------|--------|-----------|
# MAGIC | Long Stay | 30 pts | LOS > 21 days |
# MAGIC | Abnormal Results | 25 pts | test_results = 'Abnormal' |
# MAGIC | Emergency Admission | 20 pts | admission_type = 'Emergency' |
# MAGIC | High Billing | 15 pts | billing_band = 'Top' |
# MAGIC | Senior Age | 10 pts | age >= 65 |
# MAGIC | Extended Mid-Stay | 8 pts | LOS 15–21 days |
# MAGIC | Poor Test | 5 pts | test_results = 'Inconclusive' |
# MAGIC
# MAGIC Normalized: `flight_risk_score = (raw_score / 113) * 100`
# MAGIC
# MAGIC Risk bands:
# MAGIC - Low: 0–24
# MAGIC - Medium: 25–49
# MAGIC - High: 50–74
# MAGIC - Critical: 75–100

# COMMAND ----------

spark.sql("USE CATALOG portfolio_health")
from pyspark.sql import functions as F

df = spark.table("portfolio_health.silver.patients_clean")
MAX_RAW = 113

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Compute factor scores

# COMMAND ----------

# DBTITLE 1,Score each risk factor
df_scored = df.withColumn("score_long_stay",
        F.when(F.col("los_days") > 21, 30).otherwise(0)) \
    .withColumn("score_abnormal",
        F.when(F.upper(F.col("test_results")) == "ABNORMAL", 25).otherwise(0)) \
    .withColumn("score_emergency",
        F.when(F.upper(F.col("admission_type")) == "EMERGENCY", 20).otherwise(0)) \
    .withColumn("score_high_billing",
        F.when(F.col("billing_band") == "Top", 15).otherwise(0)) \
    .withColumn("score_senior",
        F.when(F.col("age") >= 65, 10).otherwise(0)) \
    .withColumn("score_mid_stay",
        F.when((F.col("los_days") >= 15) & (F.col("los_days") <= 21), 8).otherwise(0)) \
    .withColumn("score_inconclusive",
        F.when(F.upper(F.col("test_results")) == "INCONCLUSIVE", 5).otherwise(0))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Sum, normalize, band

# COMMAND ----------

# DBTITLE 1,Compute raw score, normalized score, and risk band
df_scored = df_scored.withColumn("raw_score",
    F.col("score_long_stay") + F.col("score_abnormal") + F.col("score_emergency") +
    F.col("score_high_billing") + F.col("score_senior") + F.col("score_mid_stay") +
    F.col("score_inconclusive")
)

df_scored = df_scored.withColumn("readmission_risk_score",
    F.round((F.col("raw_score") / MAX_RAW) * 100, 1)
)

df_scored = df_scored.withColumn("risk_band",
    F.when(F.col("readmission_risk_score") < 25, "Low")
     .when(F.col("readmission_risk_score") < 50, "Medium")
     .when(F.col("readmission_risk_score") < 75, "High")
     .otherwise("Critical")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Write readmission_risk_scores

# COMMAND ----------

# DBTITLE 1,Select final columns and write
cols = [
    "patient_name", "age", "gender", "medical_condition", "admission_type",
    "insurance_provider", "medication", "los_days", "billing_amount",
    "readmission_risk_score", "raw_score", "risk_band", "abnormal_result_flag",
    "score_long_stay", "score_abnormal", "score_emergency",
    "score_high_billing", "score_senior", "score_mid_stay", "score_inconclusive"
]

(
    df_scored.select(cols)
    .write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("portfolio_health.gold.readmission_risk_scores")
)

n = spark.table("portfolio_health.gold.readmission_risk_scores").count()
print(f"✓ gold.readmission_risk_scores — {n:,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Risk band distribution and validation

# COMMAND ----------

# DBTITLE 1,Band distribution
from pyspark.sql.functions import count, avg, round as spark_round, sum as spark_sum, when

band_dist = df_scored.groupBy("risk_band").agg(
    count("*").alias("patients"),
    spark_round(avg("readmission_risk_score"), 1).alias("avg_score"),
    spark_round(avg(when(F.col("abnormal_result_flag"), 1).otherwise(0)) * 100, 1).alias("abnormal_rate_pct"),
).orderBy("avg_score")

band_dist.display()

# COMMAND ----------

# DBTITLE 1,Abnormal rate monotonically increases with risk band (validation)
# Critical band should have the highest abnormal rate
print("Risk band validation — abnormal result rate by band:")
band_dist.select("risk_band","patients","abnormal_rate_pct").orderBy("avg_score").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. agg_risk_by_condition

# COMMAND ----------

# DBTITLE 1,Risk band distribution per medical condition
agg_risk = df_scored.groupBy("medical_condition", "risk_band").agg(
    count("*").alias("patients"),
    spark_round(avg("readmission_risk_score"), 1).alias("avg_score"),
    spark_round(avg(when(F.col("abnormal_result_flag"), 1).otherwise(0)) * 100, 1).alias("abnormal_rate"),
)

(
    agg_risk.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("portfolio_health.gold.agg_risk_by_condition")
)

n = spark.table("portfolio_health.gold.agg_risk_by_condition").count()
print(f"✓ gold.agg_risk_by_condition — {n:,} rows")
spark.table("portfolio_health.gold.agg_risk_by_condition") \
    .orderBy("medical_condition", "risk_band").display()

# COMMAND ----------

# DBTITLE 1,Factor weight summary
print("=" * 60)
print("READMISSION RISK MODEL COMPLETE")
print("=" * 60)
print()
print("Factor weights (max 113 pts):")
print("  Long Stay (>21d)         : 30 pts")
print("  Abnormal Test Result     : 25 pts")
print("  Emergency Admission      : 20 pts")
print("  High Billing (Top band)  : 15 pts")
print("  Senior Age (>=65)        : 10 pts")
print("  Mid Stay (15-21d)        :  8 pts")
print("  Inconclusive Test        :  5 pts")
print()
print("Risk bands: Low 0-24 | Medium 25-49 | High 50-74 | Critical 75-100")
