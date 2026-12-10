# Databricks notebook source
# MAGIC %md
# MAGIC # Akahu → bronze
# MAGIC Python only for the API calls; everything else is SQL.
# MAGIC Idempotent: settled transactions and accounts are `MERGE`d on Akahu `_id`; pending is a replaced snapshot.
# MAGIC
# MAGIC Tokens come from the secret scope only. Never print, log or display them.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "finsight")
dbutils.widgets.text("secret_scope", "akahu")
dbutils.widgets.text("lookback_days", "7")          # re-pull window for late-settling txns
dbutils.widgets.text("backfill_start", "2026-01-01") # used only when bronze is empty (yyyy-MM-dd, NZ date)

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
scope = dbutils.widgets.get("secret_scope")
lookback_days = int(dbutils.widgets.get("lookback_days"))
backfill_start = dbutils.widgets.get("backfill_start")

spark.sql("USE CATALOG IDENTIFIER(:c)", args={"c": catalog})
spark.sql("USE SCHEMA IDENTIFIER(:s)", args={"s": schema})

# COMMAND ----------

import requests

BASE_URL = "https://api.akahu.io/v1"

session = requests.Session()
session.headers.update({
    "Authorization": f"Bearer {dbutils.secrets.get(scope, 'user_token')}",
    "X-Akahu-Id": dbutils.secrets.get(scope, "app_token"),
    "Accept": "application/json",
})


def akahu_get(path, params=None):
    """GET one Akahu page. Raises without echoing request headers."""
    resp = session.get(f"{BASE_URL}{path}", params=params, timeout=60)
    if resp.status_code != 200:
        # Body is Akahu's error message (no secrets); headers are deliberately not included.
        raise RuntimeError(f"Akahu {path} failed: HTTP {resp.status_code} {resp.text[:500]}")
    body = resp.json()
    if not body.get("success", False):
        raise RuntimeError(f"Akahu {path} returned success=false: {str(body)[:500]}")
    return body


def akahu_get_all(path, params=None):
    """Follow cursor.next until null."""
    params = dict(params or {})
    items = []
    while True:
        body = akahu_get(path, params)
        items.extend(body.get("items", []))
        next_cursor = (body.get("cursor") or {}).get("next")
        if not next_cursor:
            return items
        params["cursor"] = next_cursor

# COMMAND ----------

# MAGIC %md ## Work out the pull window (SQL)
# MAGIC `start` = max settled date already in bronze − lookback days, else the backfill date. Akahu's `start` is exclusive.

# COMMAND ----------

window = spark.sql("""
    SELECT
      date_format(
        coalesce(
          max(to_timestamp(get_json_object(raw_json, '$.date'))) - make_interval(0, 0, 0, :lookback_days),
          to_utc_timestamp(to_timestamp(:backfill_start), 'Pacific/Auckland')
        ),
        "yyyy-MM-dd'T'HH:mm:ss'Z'"
      ) AS start_utc,
      date_format(current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss'Z'") AS end_utc
    FROM akahu_transactions_raw
""", args={"lookback_days": lookback_days, "backfill_start": backfill_start}).first()

start_utc, end_utc = window["start_utc"], window["end_utc"]
print(f"Pulling settled transactions from {start_utc} to {end_utc}")

# COMMAND ----------

# MAGIC %md ## Call Akahu

# COMMAND ----------

import json

accounts = akahu_get_all("/accounts")
transactions = akahu_get_all("/transactions", {"start": start_utc, "end": end_utc})
pending = akahu_get_all("/transactions/pending")

print(f"accounts={len(accounts)} settled_txns={len(transactions)} pending_txns={len(pending)}")

# Land as (id, raw_json) staging views; all logic below is SQL.
stg_schema = "id STRING, raw_json STRING"
spark.createDataFrame([(a["_id"], json.dumps(a)) for a in accounts], stg_schema) \
    .createOrReplaceTempView("stg_accounts")
spark.createDataFrame([(t["_id"], json.dumps(t)) for t in transactions], stg_schema) \
    .createOrReplaceTempView("stg_transactions")
spark.createDataFrame([(None, json.dumps(p)) for p in pending], stg_schema) \
    .createOrReplaceTempView("stg_pending")

# COMMAND ----------

# MAGIC %md ## MERGE into bronze

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO akahu_accounts_raw AS t
# MAGIC USING (SELECT id, raw_json FROM stg_accounts) AS s
# MAGIC   ON t.account_id = s.id
# MAGIC WHEN MATCHED AND t.raw_json <> s.raw_json THEN
# MAGIC   UPDATE SET t.raw_json = s.raw_json, t._ingested_at = current_timestamp()
# MAGIC WHEN NOT MATCHED THEN
# MAGIC   INSERT (account_id, raw_json, _ingested_at) VALUES (s.id, s.raw_json, current_timestamp())

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO akahu_transactions_raw AS t
# MAGIC USING (SELECT id, raw_json FROM stg_transactions) AS s
# MAGIC   ON t.txn_id = s.id
# MAGIC WHEN MATCHED AND t.raw_json <> s.raw_json THEN
# MAGIC   UPDATE SET t.raw_json = s.raw_json, t._ingested_at = current_timestamp()
# MAGIC WHEN NOT MATCHED THEN
# MAGIC   INSERT (txn_id, raw_json, _ingested_at) VALUES (s.id, s.raw_json, current_timestamp())

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT OVERWRITE akahu_pending_transactions_raw (raw_json, _ingested_at)
# MAGIC SELECT raw_json, current_timestamp() FROM stg_pending

# COMMAND ----------

# MAGIC %md ## Verify: accounts and the rolling mortgage
# MAGIC Check this list against your ANZ accounts. The rolling mortgage should appear as a `LOAN` (or similar) with a balance.
# MAGIC If no loan account has a balance, the run fails on purpose: we flag it rather than fake it.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   get_json_object(raw_json, '$.name')                        AS name,
# MAGIC   get_json_object(raw_json, '$.type')                        AS type,
# MAGIC   get_json_object(raw_json, '$.connection.name')             AS bank,
# MAGIC   get_json_object(raw_json, '$.formatted_account')           AS formatted_account,
# MAGIC   CAST(get_json_object(raw_json, '$.balance.current') AS DECIMAL(14,2))   AS balance_current,
# MAGIC   CAST(get_json_object(raw_json, '$.balance.available') AS DECIMAL(14,2)) AS balance_available,
# MAGIC   get_json_object(raw_json, '$.attributes')                  AS attributes,
# MAGIC   _ingested_at
# MAGIC FROM akahu_accounts_raw
# MAGIC ORDER BY type, name

# COMMAND ----------

loan_check = spark.sql("""
    SELECT
      count(*) AS loan_accounts,
      count_if(get_json_object(raw_json, '$.balance.current') IS NOT NULL) AS loan_accounts_with_balance
    FROM akahu_accounts_raw
    WHERE get_json_object(raw_json, '$.type') = 'LOAN'
""").first()
print(f"LOAN accounts: {loan_check['loan_accounts']}, with a current balance: {loan_check['loan_accounts_with_balance']}")
if loan_check["loan_accounts_with_balance"] == 0:
    raise RuntimeError(
        "No LOAN account with a balance came through from Akahu. The rolling mortgage cannot be tracked "
        "until it does. Check the account is shared with the Akahu app (my.akahu.nz) and look at the account list above."
    )
