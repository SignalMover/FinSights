-- Databricks notebook source
-- Silver: clean transactions, accounts, daily balance snapshot, reconstructed balance history.
-- Parameters (job parameters / notebook widgets): catalog, schema
-- Idempotent: every load is a MERGE; re-running the same day changes nothing.

USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:schema);

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS transactions (
  txn_id            STRING        NOT NULL COMMENT 'Akahu _id; pending rows get a synthetic pending_<hash> id',
  account_id        STRING        NOT NULL,
  txn_ts_utc        TIMESTAMP     NOT NULL COMMENT 'Akahu date (UTC)',
  txn_date          DATE          NOT NULL COMMENT 'Transaction date in Pacific/Auckland',
  amount            DECIMAL(14,2) NOT NULL COMMENT 'Negative = money out of the account',
  balance_after     DECIMAL(14,2)          COMMENT 'Bank running balance after this txn (settled only)',
  description       STRING,
  merchant          STRING,
  nzfcc_group       STRING        COMMENT 'Akahu personal_finance group, e.g. Food',
  nzfcc_category    STRING        COMMENT 'Akahu NZFCC category, e.g. Supermarkets and grocery stores',
  txn_type          STRING        COMMENT 'Akahu type, e.g. EFTPOS, DIRECT DEBIT',
  is_pending        BOOLEAN       NOT NULL,
  akahu_updated_at  TIMESTAMP,
  _updated_at       TIMESTAMP     NOT NULL
) COMMENT 'Silver: settled + currently-pending transactions';

CREATE TABLE IF NOT EXISTS accounts (
  account_id         STRING        NOT NULL,
  name               STRING        NOT NULL,
  type               STRING,
  bank               STRING,
  balance_current    DECIMAL(14,2) COMMENT 'As reported by the bank; a loan owing is negative',
  balance_available  DECIMAL(14,2),
  _updated_at        TIMESTAMP     NOT NULL
) COMMENT 'Silver: current state of each Akahu account';

CREATE TABLE IF NOT EXISTS account_balance_daily (
  account_id         STRING        NOT NULL,
  snapshot_date      DATE          NOT NULL COMMENT 'Pacific/Auckland date of the run',
  balance_current    DECIMAL(14,2),
  balance_available  DECIMAL(14,2),
  _captured_at       TIMESTAMP     NOT NULL
) COMMENT 'Silver: one balance snapshot per account per NZ day (latest run that day wins)';

-- COMMAND ----------

-- Transactions: settled from bronze + the current pending snapshot.
-- Pending rows that are no longer pending (settled or dropped) are deleted.
MERGE INTO transactions AS t
USING (
  SELECT
    get_json_object(raw_json, '$._id')                                       AS txn_id,
    get_json_object(raw_json, '$._account')                                  AS account_id,
    to_timestamp(get_json_object(raw_json, '$.date'))                        AS txn_ts_utc,
    to_date(from_utc_timestamp(to_timestamp(get_json_object(raw_json, '$.date')), 'Pacific/Auckland')) AS txn_date,
    CAST(get_json_object(raw_json, '$.amount') AS DECIMAL(14,2))             AS amount,
    CAST(get_json_object(raw_json, '$.balance') AS DECIMAL(14,2))            AS balance_after,
    get_json_object(raw_json, '$.description')                               AS description,
    get_json_object(raw_json, '$.merchant.name')                             AS merchant,
    get_json_object(raw_json, '$.category.groups.personal_finance.name')     AS nzfcc_group,
    get_json_object(raw_json, '$.category.name')                             AS nzfcc_category,
    get_json_object(raw_json, '$.type')                                      AS txn_type,
    false                                                                    AS is_pending,
    to_timestamp(get_json_object(raw_json, '$.updated_at'))                  AS akahu_updated_at
  FROM akahu_transactions_raw

  UNION ALL

  SELECT
    -- Pending txns have no Akahu _id: hash the identifying fields (+ a sequence for exact duplicates).
    'pending_' || sha2(concat_ws('|', account_id, date_raw, CAST(amount AS STRING), description,
                                 CAST(row_number() OVER (PARTITION BY account_id, date_raw, amount, description ORDER BY raw_json) AS STRING)), 256),
    account_id, txn_ts_utc, txn_date, amount, NULL, description, NULL, NULL, NULL, txn_type, true, akahu_updated_at
  FROM (
    SELECT
      raw_json,
      get_json_object(raw_json, '$._account')                          AS account_id,
      get_json_object(raw_json, '$.date')                              AS date_raw,
      to_timestamp(get_json_object(raw_json, '$.date'))                AS txn_ts_utc,
      to_date(from_utc_timestamp(to_timestamp(get_json_object(raw_json, '$.date')), 'Pacific/Auckland')) AS txn_date,
      CAST(get_json_object(raw_json, '$.amount') AS DECIMAL(14,2))     AS amount,
      get_json_object(raw_json, '$.description')                       AS description,
      get_json_object(raw_json, '$.type')                              AS txn_type,
      to_timestamp(get_json_object(raw_json, '$.updated_at'))          AS akahu_updated_at
    FROM akahu_pending_transactions_raw
  )
) AS s
  ON t.txn_id = s.txn_id
WHEN MATCHED AND NOT (t.akahu_updated_at <=> s.akahu_updated_at) THEN UPDATE SET
  t.account_id = s.account_id, t.txn_ts_utc = s.txn_ts_utc, t.txn_date = s.txn_date, t.amount = s.amount,
  t.balance_after = s.balance_after, t.description = s.description, t.merchant = s.merchant,
  t.nzfcc_group = s.nzfcc_group, t.nzfcc_category = s.nzfcc_category, t.txn_type = s.txn_type,
  t.is_pending = s.is_pending, t.akahu_updated_at = s.akahu_updated_at, t._updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (
  txn_id, account_id, txn_ts_utc, txn_date, amount, balance_after, description, merchant,
  nzfcc_group, nzfcc_category, txn_type, is_pending, akahu_updated_at, _updated_at
) VALUES (
  s.txn_id, s.account_id, s.txn_ts_utc, s.txn_date, s.amount, s.balance_after, s.description, s.merchant,
  s.nzfcc_group, s.nzfcc_category, s.txn_type, s.is_pending, s.akahu_updated_at, current_timestamp()
)
WHEN NOT MATCHED BY SOURCE AND t.is_pending THEN DELETE;

-- COMMAND ----------

MERGE INTO accounts AS t
USING (
  SELECT
    account_id,
    get_json_object(raw_json, '$.name')                                      AS name,
    get_json_object(raw_json, '$.type')                                      AS type,
    get_json_object(raw_json, '$.connection.name')                           AS bank,
    CAST(get_json_object(raw_json, '$.balance.current') AS DECIMAL(14,2))    AS balance_current,
    CAST(get_json_object(raw_json, '$.balance.available') AS DECIMAL(14,2))  AS balance_available
  FROM akahu_accounts_raw
) AS s
  ON t.account_id = s.account_id
WHEN MATCHED AND NOT (t.name <=> s.name AND t.type <=> s.type AND t.bank <=> s.bank
                      AND t.balance_current <=> s.balance_current AND t.balance_available <=> s.balance_available) THEN UPDATE SET
  t.name = s.name, t.type = s.type, t.bank = s.bank, t.balance_current = s.balance_current,
  t.balance_available = s.balance_available, t._updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (account_id, name, type, bank, balance_current, balance_available, _updated_at)
  VALUES (s.account_id, s.name, s.type, s.bank, s.balance_current, s.balance_available, current_timestamp());

-- COMMAND ----------

-- Daily snapshot keyed on NZ date: several runs on one day overwrite that day's row, never duplicate it.
MERGE INTO account_balance_daily AS t
USING (
  SELECT
    account_id,
    to_date(from_utc_timestamp(current_timestamp(), 'Pacific/Auckland')) AS snapshot_date,
    balance_current,
    balance_available
  FROM accounts
) AS s
  ON t.account_id = s.account_id AND t.snapshot_date = s.snapshot_date
WHEN MATCHED THEN UPDATE SET
  t.balance_current = s.balance_current, t.balance_available = s.balance_available, t._captured_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (account_id, snapshot_date, balance_current, balance_available, _captured_at)
  VALUES (s.account_id, s.snapshot_date, s.balance_current, s.balance_available, current_timestamp());

-- COMMAND ----------

-- Reconstructed end-of-day balance for every NZ day since the first transaction.
-- The bank's per-txn running balance is not always in timestamp order, so instead:
--   closing(d) = opening_balance + sum(amount of settled txns up to and including day d)
-- where opening_balance is the value most txns agree on (balance_after - running sum, using only
-- txns whose timestamp is unique, so their running sum is unambiguous).
CREATE OR REPLACE VIEW v_account_balance_history
COMMENT 'Silver: reconstructed daily closing balance per account from settled transactions'
AS
WITH settled AS (
  SELECT account_id, txn_ts_utc, txn_date, amount, balance_after
  FROM transactions
  WHERE NOT is_pending
),
running AS (
  SELECT
    account_id,
    balance_after,
    sum(amount) OVER (PARTITION BY account_id ORDER BY txn_ts_utc RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_sum,
    count(*)    OVER (PARTITION BY account_id, txn_ts_utc) AS n_same_ts
  FROM settled
),
opening AS (
  SELECT account_id, opening_balance, n_agreeing
  FROM (
    SELECT
      account_id,
      balance_after - running_sum AS opening_balance,
      count(*) AS n_agreeing,
      row_number() OVER (PARTITION BY account_id ORDER BY count(*) DESC) AS rn
    FROM running
    WHERE n_same_ts = 1
    GROUP BY account_id, balance_after - running_sum
  )
  WHERE rn = 1
),
daily_sum AS (
  SELECT account_id, txn_date, sum(amount) AS day_amount, count(*) AS n_txns
  FROM settled
  GROUP BY account_id, txn_date
),
calendar AS (
  SELECT account_id, explode(sequence(min(txn_date), to_date(from_utc_timestamp(current_timestamp(), 'Pacific/Auckland')), INTERVAL 1 DAY)) AS balance_date
  FROM settled
  GROUP BY account_id
)
SELECT
  c.account_id,
  c.balance_date,
  coalesce(d.n_txns, 0) AS n_txns,
  o.opening_balance
    + sum(coalesce(d.day_amount, 0)) OVER (PARTITION BY c.account_id ORDER BY c.balance_date) AS closing_balance
FROM calendar AS c
JOIN opening AS o
  ON o.account_id = c.account_id
LEFT JOIN daily_sum AS d
  ON d.account_id = c.account_id AND d.txn_date = c.balance_date;
