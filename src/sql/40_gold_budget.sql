-- Databricks notebook source
-- Gold: transactions mapped to budget lines; budget vs actual and cash flow by month.
-- Parameters: catalog, schema
--
-- Rules:
--   * Each transaction takes the category_map rule with the lowest priority that matches it
--     (description LIKE, or exact merchant / NZFCC category, all case-insensitive).
--   * budget_line '(exclude)' = transfers and one-offs: left out of budget and cash flow.
--   * No matching rule = '(uncategorised)': counted as an expense (net) so totals reconcile,
--     and listed in v_uncategorised_transactions so the map can be fixed.
--   * The 'surplus' line (Rolling Mortgage) has no spending of its own: actual = income - expenses,
--     i.e. what the month put into the loan. Transactions mapped to it (interest) are in neither total.
--   * Reporting starts 2026-01 (agreed backfill start).

USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:schema);

-- COMMAND ----------

CREATE OR REPLACE VIEW v_transactions_categorised
COMMENT 'Gold: every transaction since 2026-01-01 with its budget line and the rule that set it'
AS
WITH matches AS (
  SELECT
    t.txn_id,
    r.budget_line,
    r.match_type,
    r.pattern,
    row_number() OVER (PARTITION BY t.txn_id ORDER BY r.priority, r.match_type, r.pattern) AS rn
  FROM transactions AS t
  JOIN category_map AS r
    ON (r.match_type = 'description'    AND t.description ILIKE r.pattern)
    OR (r.match_type = 'merchant'       AND lower(t.merchant) = lower(r.pattern))
    OR (r.match_type = 'nzfcc_category' AND lower(t.nzfcc_category) = lower(r.pattern))
),
line_types AS (
  SELECT budget_line, max(line_type) AS line_type
  FROM budget_lines
  GROUP BY budget_line
)
SELECT
  t.txn_id,
  t.account_id,
  t.txn_date,
  CAST(date_trunc('MONTH', t.txn_date) AS DATE)          AS month_start,
  t.amount,
  t.description,
  t.merchant,
  t.nzfcc_group,
  t.nzfcc_category,
  t.txn_type,
  t.is_pending,
  coalesce(m.budget_line, '(uncategorised)')              AS budget_line,
  CASE
    WHEN m.budget_line = '(exclude)' THEN 'excluded'
    WHEN m.budget_line IS NULL       THEN 'expense'
    ELSE coalesce(lt.line_type, 'expense')                -- a mapped line missing from budget_lines counts as unbudgeted spend
  END                                                     AS line_type,
  m.match_type                                            AS matched_by,
  m.pattern                                               AS matched_pattern
FROM transactions AS t
LEFT JOIN matches AS m
  ON m.txn_id = t.txn_id AND m.rn = 1
LEFT JOIN line_types AS lt
  ON lt.budget_line = m.budget_line
WHERE t.txn_date >= DATE'2026-01-01';

-- COMMAND ----------

CREATE OR REPLACE VIEW v_uncategorised_transactions
COMMENT 'Gold: transactions no category_map rule matches; add rules to seed/category_map.csv'
AS
SELECT
  txn_date,
  amount,
  description,
  merchant,
  nzfcc_group,
  nzfcc_category,
  txn_type,
  is_pending,
  txn_id
FROM v_transactions_categorised
WHERE budget_line = '(uncategorised)';

-- COMMAND ----------

-- One row per scenario x month x budget line (plus '(uncategorised)' and any mapped line not in the budget).
-- actual is positive for both spending and income. variance: positive = favourable
-- (under budget for expenses; over budget for income and surplus).
CREATE OR REPLACE VIEW v_budget_vs_actual_monthly
COMMENT 'Gold: budget vs actual per budget line per month, per scenario'
AS
WITH months AS (
  SELECT explode(sequence(DATE'2026-01-01',
                          CAST(date_trunc('MONTH', from_utc_timestamp(current_timestamp(), 'Pacific/Auckland')) AS DATE),
                          INTERVAL 1 MONTH)) AS month_start
),
scenarios AS (
  SELECT DISTINCT scenario FROM budget_lines
),
actual_by_line AS (
  SELECT
    month_start,
    budget_line,
    line_type,
    CASE WHEN line_type = 'income' THEN sum(amount) ELSE -sum(amount) END AS actual,
    count(*) AS n_txns
  FROM v_transactions_categorised
  WHERE line_type IN ('expense', 'income')
  GROUP BY month_start, budget_line, line_type
),
surplus AS (
  SELECT
    month_start,
    sum(CASE WHEN line_type = 'income' THEN actual ELSE -actual END) AS actual
  FROM actual_by_line
  GROUP BY month_start
),
lines AS (
  -- budgeted lines, plus actual-only lines (uncategorised / not in budget) for every scenario
  SELECT scenario, budget_line, line_type FROM budget_lines
  UNION
  SELECT s.scenario, a.budget_line, a.line_type
  FROM (SELECT DISTINCT budget_line, line_type FROM actual_by_line) AS a
  CROSS JOIN scenarios AS s
)
SELECT
  l.scenario,
  m.month_start,
  date_format(m.month_start, 'yyyy-MM')                                    AS month,
  l.budget_line,
  l.line_type,
  CAST(coalesce(b.monthly_amount, 0) AS DECIMAL(14,2))                     AS budget,
  CAST(coalesce(CASE WHEN l.line_type = 'surplus' THEN s.actual ELSE a.actual END, 0) AS DECIMAL(14,2)) AS actual,
  CAST(CASE WHEN l.line_type = 'expense'
            THEN coalesce(b.monthly_amount, 0) - coalesce(a.actual, 0)
            WHEN l.line_type = 'surplus'
            THEN coalesce(s.actual, 0) - coalesce(b.monthly_amount, 0)
            ELSE coalesce(a.actual, 0) - coalesce(b.monthly_amount, 0)
       END AS DECIMAL(14,2))                                               AS variance,
  CAST(try_divide(CASE WHEN l.line_type = 'surplus' THEN s.actual ELSE a.actual END,
                  nullif(b.monthly_amount, 0)) AS DECIMAL(9,4))            AS pct_used,
  coalesce(a.n_txns, 0)                                                    AS n_txns
FROM lines AS l
CROSS JOIN months AS m
LEFT JOIN budget_lines AS b
  ON b.scenario = l.scenario AND b.budget_line = l.budget_line
 AND (b.valid_to IS NULL OR m.month_start <= b.valid_to)
LEFT JOIN actual_by_line AS a
  ON a.month_start = m.month_start AND a.budget_line = l.budget_line
LEFT JOIN surplus AS s
  ON s.month_start = m.month_start;

-- COMMAND ----------

-- Income, expenses, remaining (= surplus into the rolling mortgage) and % remaining, actual and budget.
CREATE OR REPLACE VIEW v_cashflow_monthly
COMMENT 'Gold: monthly cash flow, actual and budget, per scenario'
AS
SELECT
  scenario,
  month_start,
  month,
  sum(CASE WHEN line_type = 'income'  THEN actual ELSE 0 END)                       AS income,
  sum(CASE WHEN line_type = 'expense' THEN actual ELSE 0 END)                       AS expenses,
  sum(CASE WHEN line_type = 'income'  THEN actual WHEN line_type = 'expense' THEN -actual ELSE 0 END) AS remaining,
  CAST(try_divide(sum(CASE WHEN line_type = 'income' THEN actual WHEN line_type = 'expense' THEN -actual ELSE 0 END),
                  nullif(sum(CASE WHEN line_type = 'income' THEN actual ELSE 0 END), 0)) AS DECIMAL(9,4)) AS pct_remaining,
  sum(CASE WHEN line_type = 'income'  THEN budget ELSE 0 END)                       AS budget_income,
  sum(CASE WHEN line_type = 'expense' THEN budget ELSE 0 END)                       AS budget_expenses,
  sum(CASE WHEN line_type = 'income'  THEN budget WHEN line_type = 'expense' THEN -budget ELSE 0 END) AS budget_remaining,
  CAST(try_divide(sum(CASE WHEN line_type = 'income' THEN budget WHEN line_type = 'expense' THEN -budget ELSE 0 END),
                  nullif(sum(CASE WHEN line_type = 'income' THEN budget ELSE 0 END), 0)) AS DECIMAL(9,4)) AS budget_pct_remaining
FROM v_budget_vs_actual_monthly
GROUP BY scenario, month_start, month;
