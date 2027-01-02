# Databricks notebook source
# MAGIC %md
# MAGIC # Fraud rules: re-evaluate every account that has new transactions

# COMMAND ----------
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

dbutils.widgets.text("catalog", "banking_dev")
dbutils.widgets.text("replay_date", "")      # e.g. 2026-12-02 to replay one day
cat = dbutils.widgets.get("catalog")
replay = dbutils.widgets.get("replay_date").strip()
CHK = f"/Volumes/{cat}/landing/checkpoints/fraud_rules"
ALERTS, RULES = f"{cat}.gold.fraud_alerts", f"{cat}.ops.rule_config"

# COMMAND ----------
spark.sql(f"CREATE TABLE IF NOT EXISTS {RULES} (name STRING, value BIGINT)")
spark.sql(f"""MERGE INTO {RULES} t USING (SELECT * FROM VALUES
  ('velocity_count',5), ('velocity_seconds',300), ('travel_seconds',3600),
  ('high_value_inr',200000), ('failed_logins',3), ('login_seconds',600) AS s(name,value)) s
  ON t.name = s.name WHEN NOT MATCHED THEN INSERT *""")
cfg = {r["name"]: r["value"] for r in spark.table(RULES).collect()}

spark.sql(f"""CREATE TABLE IF NOT EXISTS {ALERTS} (alert_key STRING, rule STRING, account_id STRING,
  txn_id STRING, txn_ts TIMESTAMP, evidence STRING, detected_at TIMESTAMP)""")

# COMMAND ----------
def alerts(df, rule, key, evidence):
    return df.select(F.concat_ws("|", F.lit(rule), key).alias("alert_key"), F.lit(rule).alias("rule"),
                     "account_id", "txn_id", "txn_ts", evidence.cast("string").alias("evidence"),
                     F.current_timestamp().alias("detected_at"))

def evaluate(s, accounts):
    t = s.table(f"{cat}.silver.transactions").join(accounts, "account_id", "left_semi")
    sec = F.col("txn_ts").cast("long")

    # R1 velocity: one alert per account and day
    w = (Window.partitionBy("account_id").orderBy(sec)
         .rangeBetween(-(cfg["velocity_seconds"] - 1), 0))
    v = t.withColumn("n", F.count("*").over(w)).filter(F.col("n") >= cfg["velocity_count"])
    first = Window.partitionBy("account_id", F.to_date("txn_ts")).orderBy("txn_ts", "txn_id")
    v = v.withColumn("rn", F.row_number().over(first)).filter("rn = 1")
    r1 = alerts(v, "R1_VELOCITY", F.concat_ws("|", "account_id", F.to_date("txn_ts")), F.col("n"))

    # R2 impossible travel
    o = Window.partitionBy("account_id").orderBy("txn_ts", "txn_id")
    tr = (t.filter("channel IN ('POS','ATM')")
          .withColumn("prev_city", F.lag("city").over(o))
          .withColumn("prev_sec", F.lag(sec).over(o))
          .filter((F.col("city") != F.col("prev_city")) &
                  (sec - F.col("prev_sec") <= cfg["travel_seconds"])))
    r2 = alerts(tr, "R2_TRAVEL", F.col("txn_id"), F.concat_ws(" to ", "prev_city", "city"))

    # R3 high value in INR
    fx = s.table(f"{cat}.silver.fx_rates").select("rate_date", "currency", "rate_to_inr")
    hv = (t.withColumn("rate_date", F.to_date("txn_ts")).join(fx, ["rate_date", "currency"])
          .withColumn("inr", F.col("amount") * F.col("rate_to_inr"))
          .filter(F.col("inr") > cfg["high_value_inr"]))
    r3 = alerts(hv, "R3_HIGH_VALUE", F.col("txn_id"), F.col("inr"))

    # R4 blacklisted merchant
    black = s.table(f"{cat}.silver.merchants").filter("is_blacklisted").select("merchant_id")
    r4 = alerts(t.join(black, "merchant_id"), "R4_BLACKLIST", F.col("txn_id"), F.col("merchant_id"))

    # R5 failed logins before an online transaction
    fail = (s.table(f"{cat}.silver.logins").filter("NOT success")
            .select("account_id", F.col("login_ts").cast("long").alias("login_sec")))
    la = (t.filter("channel = 'ECOM'").join(fail, "account_id")
          .filter((F.col("login_sec") <= sec) & (F.col("login_sec") >= sec - cfg["login_seconds"]))
          .groupBy("account_id", "txn_id", "txn_ts").count()
          .filter(F.col("count") >= cfg["failed_logins"]))
    r5 = alerts(la, "R5_LOGIN_ATTACK", F.col("txn_id"), F.col("count"))

    out = r1.unionByName(r2).unionByName(r3).unionByName(r4).unionByName(r5)
    (DeltaTable.forName(s, ALERTS).alias("t")
        .merge(out.alias("s"), "t.alert_key = s.alert_key")
        .whenNotMatchedInsertAll().execute())

# COMMAND ----------
def handler(df, batch_id):
    evaluate(df.sparkSession, df.select("account_id").distinct())

if replay:
    day = F.to_date(F.lit(replay))
    DeltaTable.forName(spark, ALERTS).delete(F.to_date("txn_ts") == day)
    evaluate(spark, spark.table(f"{cat}.silver.transactions")
             .filter(F.to_date("txn_ts") == day).select("account_id").distinct())
else:
    (spark.readStream.table(f"{cat}.silver.transactions")
        .writeStream.foreachBatch(handler)
        .option("checkpointLocation", CHK)
        .trigger(availableNow=True).start().awaitTermination())

display(spark.table(ALERTS).groupBy("rule").count().orderBy("rule"))
