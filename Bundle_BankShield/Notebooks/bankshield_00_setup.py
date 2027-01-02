# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # BankShield setup and live-feed simulator
# MAGIC 1. Run the first two code cells. 2. Upload bankshield_data.zip to the `setup` volume. 3. Run the rest.

# COMMAND ----------

dbutils.widgets.text("catalog", "banking_dev")
cat = dbutils.widgets.get("catalog")

# COMMAND ----------

if cat not in [r[0] for r in spark.sql("SHOW CATALOGS").collect()]:
    spark.sql(f"CREATE CATALOG {cat}")
for s in ["landing", "bronze", "silver", "gold", "ops"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cat}.{s}")
for v in ["setup", "files", "checkpoints"]:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {cat}.landing.{v}")

# COMMAND ----------

import zipfile, shutil, os, glob

base = f"/Volumes/{cat}/landing"
zip_path = f"{base}/setup/bankshield_data.zip"
size = os.path.getsize(zip_path)
assert size == 409644, f"Incomplete or wrong zip: {size} bytes, expected 409644"

shutil.copyfile(zip_path, "/tmp/bankshield.zip")
shutil.rmtree("/tmp/bs", ignore_errors=True)
with zipfile.ZipFile("/tmp/bankshield.zip") as z:
    assert z.testzip() is None, "Zip is corrupted"
    z.extractall("/tmp/bs")

SRC = f"{base}/setup/bankshield_data"
for root, _, files in os.walk("/tmp/bs/bankshield_data"):
    target = root.replace("/tmp/bs/bankshield_data", SRC)
    os.makedirs(target, exist_ok=True)
    for f in files:
        shutil.copyfile(os.path.join(root, f), os.path.join(target, f))
print("Data files:", len(glob.glob(f"{SRC}/*/*/*/*")))

# COMMAND ----------

def release_batch(n):
    """Drop batch n into the landing volume, as source systems would."""
    b = f"batch_{n:02d}"
    for folder in glob.glob(f"{SRC}/*/*/{b}"):
        source = folder.split("/")[-2]
        shutil.copytree(folder, f"{base}/files/{source}/{b}", dirs_exist_ok=True)
    print(f"Released {b}")

# COMMAND ----------

release_batch(1)

# COMMAND ----------

print(spark.read.parquet(f"{base}/files/transactions/batch_01").count())
