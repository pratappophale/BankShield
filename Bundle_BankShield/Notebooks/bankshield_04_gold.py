# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: incremental fact (Change Data Feed), dimensions and summaries

# COMMAND ----------
from pyspark.sql import functions as F
from delta.tables import DeltaTable

dbutils.widgets.text("catalog", "banking_dev")
cat = dbutils.widgets.get("catalog")
CHK = f"/Volumes/{cat}/landing/checkpoints/gold/fact_transaction"
FACT = f"{cat}.gold.fact_transaction"

def save(df, name):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{cat}.gold.{name}")

# COMMAND ----------
def build_fact(df, batch_id):
    s = df.sparkSession
    t = (df.filter("_change_type IN ('insert','update_postimage')")
         .drop("_change_type", "_commit_version", "_commit_timestamp", "_ingested_at",
               "is_unknown_account")
         .withColumn("rate_date", F.to_date("txn_ts")).alias("t"))
    fx = s.table(f"{cat}.silver.fx_rates").select("rate_date", "currency", "rate_to_inr")
    acc = s.table(f"{cat}.silver.accounts_scd2").alias("a")
    on = ((F.col("t.account_id") == F.col("a.account_id")) &
          (F.col("t.txn_ts") >= F.col("a.valid_from")) &
          (F.col("a.valid_to").isNull() | (F.col("t.txn_ts") < F.col("a.valid_to"))))
    out = (t.join(fx, ["rate_date", "currency"], "left")
           .join(acc, on, "left")
           .select("t.*", "rate_to_inr",
                   F.round(F.col("t.amount") * F.col("rate_to_inr"), 2).alias("amount_inr"),
                   F.col("a.customer_id"), F.col("a.status").alias("account_status"),
                   F.col("a.valid_from").alias("account_version_from")))
    if not s.catalog.tableExists(FACT):
        out.limit(0).write.saveAsTable(FACT)
    (DeltaTable.forName(s, FACT).alias("f")
        .merge(out.alias("s"), "f.txn_id = s.txn_id")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())

(spark.readStream.option("readChangeFeed", "true").table(f"{cat}.silver.transactions")
    .writeStream.foreachBatch(build_fact)
    .option("checkpointLocation", CHK)
    .trigger(availableNow=True).start().awaitTermination())

# COMMAND ----------
save(spark.table(f"{cat}.silver.accounts_scd2"), "dim_account")
save(spark.table(f"{cat}.silver.customers_scd2").drop("full_name", "email"), "dim_customer")
save(spark.table(f"{cat}.silver.merchants"), "dim_merchant")

# COMMAND ----------
fact, alerts = spark.table(FACT), spark.table(f"{cat}.gold.fraud_alerts")
per_day = (alerts.groupBy("account_id", F.to_date("txn_ts").alias("date"))
           .agg(F.count("*").alias("alerts")))
save(fact.groupBy("account_id", F.to_date("txn_ts").alias("date"))
     .agg(F.count("*").alias("txn_count"), F.sum("amount_inr").alias("total_inr"))
     .join(per_day, ["account_id", "date"], "left").fillna(0, ["alerts"]), "account_risk_daily")

# COMMAND ----------
if spark.catalog.tableExists(f"{cat}.silver.chargebacks"):
    cb = spark.table(f"{cat}.silver.chargebacks").select("txn_id").distinct()
else:
    cb = spark.createDataFrame([], "txn_id string")
perf = (alerts.join(cb.withColumn("hit", F.lit(1)), "txn_id", "left")
        .groupBy("rule").agg(F.count("*").alias("alerts"), F.count("hit").alias("confirmed"))
        .withColumn("precision", F.round(F.col("confirmed") / F.col("alerts"), 2)))
save(perf, "rule_performance")
display(perf.orderBy("rule"))
