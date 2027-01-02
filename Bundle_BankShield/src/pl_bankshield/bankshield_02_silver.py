# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Silver: clean, deduplicate, MERGE and SCD2

# COMMAND ----------

# Steps 1-2: setup
import uuid
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

dbutils.widgets.text("catalog", "banking_dev")
cat = dbutils.widgets.get("catalog")
CHK = f"/Volumes/{cat}/landing/checkpoints/silver"

# COMMAND ----------

# Steps 3-5: common helpers
def latest(df, keys):
    w = Window.partitionBy(*keys).orderBy(F.col("_ingested_at").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")

def merge(df, table, keys, insert_only=False, cdf=False):
    s, name = df.sparkSession, f"{cat}.{table}"
    if not s.catalog.tableExists(name):
        df.limit(0).write.saveAsTable(name)
        if cdf:   # enable before the first insert so every change is captured
            s.sql(f"ALTER TABLE {name} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    cond = " AND ".join(f"t.{k} <=> s.{k}" for k in keys)
    m = DeltaTable.forName(s, name).alias("t").merge(df.alias("s"), cond)
    if not insert_only:
        m = m.whenMatchedUpdateAll()
    m.whenNotMatchedInsertAll().execute()

def run(source, handler):
    if not spark.catalog.tableExists(f"{cat}.bronze.{source}"):
        return print("skipped, no Bronze table yet:", source)
    for attempt in (1, 2, 3):   # a new Bronze column stops the stream once
        try:
            (spark.readStream.table(f"{cat}.bronze.{source}")
                .writeStream.foreachBatch(handler)
                .option("checkpointLocation", f"{CHK}/{source}")
                .trigger(availableNow=True).start().awaitTermination())
            return print("done:", source)
        except Exception as e:
            if attempt == 3:
                raise
            print(f"retrying {source}: {str(e)[:200]}")

def clean(df):
    return df.drop("_rescued_data", "_source_file")

# COMMAND ----------

# Steps 6-7: reference data
def merchants(df, batch_id):
    df = clean(df).withColumn("is_blacklisted", F.col("is_blacklisted").cast("boolean"))
    merge(latest(df, ["merchant_id"]), "silver.merchants", ["merchant_id"])

def fx_rates(df, batch_id):
    df = (clean(df).withColumn("rate_date", F.to_date("rate_date"))
          .withColumn("rate_to_inr", F.col("rate_to_inr").cast("decimal(18,4)")))
    merge(latest(df, ["rate_date", "currency"]), "silver.fx_rates", ["rate_date", "currency"])

# COMMAND ----------

# Steps 8-9: SCD Type 2 for accounts and customers
def scd2(entity, key):
    def handler(df, batch_id):
        s, name = df.sparkSession, f"{cat}.silver.{entity}_scd2"
        df = clean(df).withColumn("updated_at", F.to_timestamp("updated_at"))
        if entity == "accounts":
            df = df.withColumn("credit_limit", F.col("credit_limit").cast("decimal(18,2)"))
        w = Window.partitionBy(key).orderBy("updated_at")
        ranked = df.dropDuplicates([key, "updated_at"]).withColumn("_rn", F.row_number().over(w))

        def shape(x):
            return (x.withColumn("valid_from", F.col("updated_at"))
                     .withColumn("valid_to", F.lit(None).cast("timestamp"))
                     .withColumn("is_current", F.lit(True))
                     .drop("_rn", "updated_at", "_ingested_at"))

        if not s.catalog.tableExists(name):
            shape(ranked).limit(0).write.saveAsTable(name)

        # apply one change per key at a time, oldest first
        for i in range(1, (ranked.agg(F.max("_rn")).first()[0] or 0) + 1):
            chg = ranked.filter(F.col("_rn") == i)
            (DeltaTable.forName(s, name).alias("t")
                .merge(chg.alias("s"),
                       f"t.{key} = s.{key} AND t.is_current AND s.updated_at > t.valid_from")
                .whenMatchedUpdate(set={"valid_to": "s.updated_at", "is_current": "false"})
                .execute())
            done = s.table(name).select(F.col(key).alias("_k"), F.col("valid_from").alias("_vf"))
            new = chg.join(done, (F.col(key) == F.col("_k")) & (F.col("_vf") >= F.col("updated_at")),
                           "left_anti")
            shape(new).write.mode("append").saveAsTable(name)
    return handler

# COMMAND ----------

# Step 10: logins
def logins(df, batch_id):
    df = (clean(df).withColumn("login_ts", F.to_timestamp("login_ts"))
          .withColumn("success", F.col("success").cast("boolean")))
    merge(latest(df, ["login_id"]), "silver.logins", ["login_id"], insert_only=True)

# COMMAND ----------

# Step 11: transactions
def transactions(df, batch_id):
    s = df.sparkSession
    if "entry_mode" not in df.columns:
        df = df.withColumn("entry_mode", F.lit(None).cast("string"))
    df = (clean(df)
          .withColumn("txn_ts", F.to_timestamp("txn_ts"))
          .withColumn("amount", F.col("amount").cast("decimal(18,2)"))
          .withColumn("latitude", F.col("latitude").cast("double"))
          .withColumn("longitude", F.col("longitude").cast("double"))
          .withColumn("reject_reason",
                      F.when(F.col("account_id").isNull(), "NULL_ACCOUNT")
                       .when(F.col("amount").isNull() | (F.col("amount") <= 0), "BAD_AMOUNT")))

    bad = df.filter("reject_reason IS NOT NULL")
    merge(latest(bad, ["txn_id", "reject_reason"]), "ops.quarantine",
          ["txn_id", "reject_reason"], insert_only=True)

    good = latest(df.filter("reject_reason IS NULL").drop("reject_reason"), ["txn_id"])
    accounts = (s.table(f"{cat}.silver.accounts_scd2").select("account_id").distinct()
                .withColumn("_acc", F.lit(True)))
    shops = s.table(f"{cat}.silver.merchants").select("merchant_id").withColumn("_mer", F.lit(True))
    good = (good.join(accounts, "account_id", "left")
                .join(shops, "merchant_id", "left")
                .withColumn("is_unknown_account", F.col("_acc").isNull())
                .withColumn("is_unknown_merchant", F.col("_mer").isNull())
                .drop("_acc", "_mer"))
    merge(good, "silver.transactions", ["txn_id"], insert_only=True, cdf=True)

# COMMAND ----------

# Step 12: chargebacks
def chargebacks(df, batch_id):
    df = clean(df).withColumn("reported_ts", F.to_timestamp("reported_ts"))
    merge(latest(df, ["chargeback_id"]), "silver.chargebacks", ["chargeback_id"], insert_only=True)

# COMMAND ----------

# Steps 13-14: run in order (CDF is switched on inside merge)
run("merchants", merchants)
run("fx_rates", fx_rates)
run("customers", scd2("customers", "customer_id"))
run("accounts", scd2("accounts", "account_id"))
run("transactions", transactions)
run("logins", logins)
run("chargebacks", chargebacks)

# COMMAND ----------

# Step 15: uniqueness check and audit
checks = {"silver.merchants": ["merchant_id"], "silver.fx_rates": ["rate_date", "currency"],
          "silver.customers_scd2": ["customer_id", "valid_from"],
          "silver.accounts_scd2": ["account_id", "valid_from"],
          "silver.transactions": ["txn_id"], "silver.logins": ["login_id"],
          "silver.chargebacks": ["chargeback_id"], "ops.quarantine": ["txn_id", "reject_reason"]}
run_id, rows, failed = str(uuid.uuid4()), [], []
for table, keys in checks.items():
    if not spark.catalog.tableExists(f"{cat}.{table}"):
        continue
    df = spark.table(f"{cat}.{table}")
    total = df.count()
    ok = total == df.select(*keys).distinct().count()
    if not ok:
        failed.append(table)
    rows.append((run_id, "silver", table, "SUCCESS" if ok else "FAILED", total,
                 "" if ok else "duplicate keys"))

audit = spark.createDataFrame(rows, "run_id string, layer string, source_name string, "
                              "status string, rows_loaded long, message string")
audit = audit.withColumn("logged_at", F.current_timestamp())
audit.write.mode("append").saveAsTable(f"{cat}.ops.run_audit")
display(audit)
if failed:
    raise Exception(f"Duplicate keys in: {failed}")
