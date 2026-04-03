# Databricks notebook source
# MAGIC %md
# MAGIC # Workspace Setup — portfolio_health Catalog
# MAGIC
# MAGIC Run this notebook **once** to provision all schemas and volumes required for the
# MAGIC Healthcare Patient Analytics pipeline.
# MAGIC Requires: Unity Catalog enabled, `portfolio_health` catalog already exists.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Verify catalog

# COMMAND ----------

# DBTITLE 1,Confirm catalog exists
spark.sql("SHOW CATALOGS").filter("catalog = 'portfolio_health'").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Landing Zone — raw file uploads

# COMMAND ----------

# DBTITLE 1,Create landing_zone schema
spark.sql("""
    CREATE SCHEMA IF NOT EXISTS portfolio_health.landing_zone
    COMMENT 'Landing zone for raw uploaded files — Healthcare Patient Records CSV and future datasets'
""")
print("✓ Schema portfolio_health.landing_zone ready")

# COMMAND ----------

# DBTITLE 1,Create raw_files volume (upload CSVs here)
spark.sql("""
    CREATE VOLUME IF NOT EXISTS portfolio_health.landing_zone.raw_files
    COMMENT 'External volume for raw CSV uploads — upload Healthcare Patient Records file here before Bronze ingestion'
""")
print("✓ Volume portfolio_health.landing_zone.raw_files ready")
print("  Upload path: /Volumes/portfolio_health/landing_zone/raw_files/")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Bronze schema — raw Delta tables

# COMMAND ----------

# DBTITLE 1,Create bronze schema
spark.sql("""
    CREATE SCHEMA IF NOT EXISTS portfolio_health.bronze
    COMMENT 'Bronze layer — raw ingested Delta tables with audit columns, no transformations'
""")
print("✓ Schema portfolio_health.bronze ready")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Silver schema — cleansed & enriched tables

# COMMAND ----------

# DBTITLE 1,Create silver schema
spark.sql("""
    CREATE SCHEMA IF NOT EXISTS portfolio_health.silver
    COMMENT 'Silver layer — cleaned and enriched patient data with derived business columns (LOS bands, age bands, billing bands, abnormal flags)'
""")
print("✓ Schema portfolio_health.silver ready")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Gold schema — business aggregates

# COMMAND ----------

# DBTITLE 1,Create gold schema
spark.sql("""
    CREATE SCHEMA IF NOT EXISTS portfolio_health.gold
    COMMENT 'Gold layer — reporting-ready aggregates, fact tables, and readmission risk model scores for Power BI and HTML report'
""")
print("✓ Schema portfolio_health.gold ready")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Verify all schemas

# COMMAND ----------

# DBTITLE 1,List all schemas in portfolio_health
schemas = spark.sql("SHOW SCHEMAS IN portfolio_health").collect()
print("Schemas in portfolio_health:")
for s in schemas:
    print(f"  • {s['databaseName']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Verify volume and confirm upload path

# COMMAND ----------

# DBTITLE 1,Show volume details
spark.sql("SHOW VOLUMES IN portfolio_health.landing_zone").display()

# COMMAND ----------

# DBTITLE 1,Print upload instructions
UPLOAD_PATH = "/Volumes/portfolio_health/landing_zone/raw_files/"

print("=" * 60)
print("SETUP COMPLETE")
print("=" * 60)
print()
print("Upload the following file to:")
print(f"  {UPLOAD_PATH}")
print()
print("  ✓ healthcare_dataset.csv")
print()
print("Source: Kaggle — Healthcare Dataset (Synthetic Patient Records)")
print("Rows: 55,500 patients | Columns: 15")
print()
print("Then run notebooks in order:")
print("  01_bronze_ingestion.py")
print("  02_silver_transform.py")
print("  03_gold_aggregates.py")
print("  04_readmission_risk_model.py")
print("  05_cross_tab_aggregates.py")
print("=" * 60)
