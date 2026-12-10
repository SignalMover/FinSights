-- Databricks notebook source
-- Gold: rolling mortgage amortisation schedule and actual vs schedule.
-- Parameters: catalog, schema

USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:schema);

-- COMMAND ----------

-- Amortisation schedule as a SQL table function (no recursion). Closed form, r = annual_rate / periods_per_year:
--   balance_k = P*(1+r)^k - pmt*((1+r)^k - 1)/r
-- The last period pays only what is left. A table function lets the check below test the
-- formula with known inputs, using exactly the same code as the live view.
CREATE OR REPLACE FUNCTION fn_amortisation_schedule(
  p_principal           DECIMAL(14,2),
  p_annual_rate         DECIMAL(9,6),
  p_payment             DECIMAL(14,2),
  p_periods_per_year    INT,
  p_first_payment_date  DATE
)
RETURNS TABLE (
  period               INT,
  payment_date         DATE,
  opening_balance      DECIMAL(14,2),
  payment              DECIMAL(14,2),
  interest             DECIMAL(14,2),
  principal_paid       DECIMAL(14,2),
  closing_balance      DECIMAL(14,2),
  cumulative_interest  DECIMAL(14,2)
)
COMMENT 'Closed-form amortisation schedule for one loan'
RETURN
  -- Parameters are only referenced here, as plain projections: Databricks cannot decorrelate
  -- parameter references inside larger expressions when the function is called via LATERAL.
  WITH inputs AS (
    SELECT
      p_principal           AS principal_in,
      p_annual_rate         AS annual_rate_in,
      p_payment             AS payment_in,
      p_periods_per_year    AS ppy,
      p_first_payment_date  AS first_date
  ),
  params AS (
    SELECT
      CAST(principal_in AS DOUBLE)                 AS pr,
      CAST(annual_rate_in AS DOUBLE) / ppy         AS r,
      CAST(payment_in AS DOUBLE)                   AS pmt,
      ppy,
      first_date
    FROM inputs
  ),
  n AS (
    SELECT
      pr, r, pmt, ppy, first_date,
      -- Periods to pay off. Payment must exceed the first period's interest, otherwise the loan never ends.
      CASE WHEN pmt > pr * r
           THEN CAST(ceil(-ln(1 - pr * r / pmt) / ln(1 + r) - 1e-9) AS INT)
           ELSE raise_error('fn_amortisation_schedule: payment does not cover interest')
      END AS n_periods
    FROM params
  ),
  periods AS (
    SELECT pr, r, pmt, ppy, first_date, explode(sequence(1, n_periods)) AS k
    FROM n
  ),
  balances AS (
    SELECT
      k,
      greatest(pr * pow(1 + r, k - 1) - pmt * (pow(1 + r, k - 1) - 1) / r, 0) AS open_bal,
      r, pmt, ppy, first_date
    FROM periods
  ),
  flows AS (
    SELECT
      k,
      ppy,
      first_date,
      open_bal,
      open_bal * r                                AS interest,
      least(pmt - open_bal * r, open_bal)         AS principal_paid
    FROM balances
  )
  SELECT
    CAST(k AS INT)                                                     AS period,
    CASE ppy
      WHEN 26 THEN date_add(first_date, 14 * (k - 1))
      WHEN 52 THEN date_add(first_date, 7 * (k - 1))
      WHEN 12 THEN add_months(first_date, k - 1)
      ELSE raise_error('fn_amortisation_schedule: periods_per_year must be 12, 26 or 52')
    END                                                                AS payment_date,
    CAST(round(open_bal, 2) AS DECIMAL(14,2))                          AS opening_balance,
    CAST(round(interest + principal_paid, 2) AS DECIMAL(14,2))         AS payment,
    CAST(round(interest, 2) AS DECIMAL(14,2))                          AS interest,
    CAST(round(principal_paid, 2) AS DECIMAL(14,2))                    AS principal_paid,
    CAST(round(open_bal - principal_paid, 2) AS DECIMAL(14,2))         AS closing_balance,
    CAST(sum(round(interest, 2)) OVER (ORDER BY k) AS DECIMAL(14,2))   AS cumulative_interest  -- sum of rounded period interest, as the spreadsheet does
  FROM flows;

-- COMMAND ----------

CREATE OR REPLACE VIEW v_mortgage_schedule
COMMENT 'Gold: amortisation schedule per loan in mortgage_params'
AS
SELECT
  mp.loan_name,
  s.period,
  s.payment_date,
  s.opening_balance,
  s.payment,
  s.interest,
  s.principal_paid,
  s.closing_balance,
  s.cumulative_interest
FROM mortgage_params AS mp,
  LATERAL fn_amortisation_schedule(mp.principal, mp.annual_rate, mp.payment, mp.periods_per_year, mp.first_payment_date) AS s;

-- COMMAND ----------

-- One row per loan per NZ day, from the drawdown (start_date) to the final payment.
-- scheduled_balance: the closing balance of the latest payment on or before the date (the principal before the first payment).
-- actual_balance:    amount owing (positive). Uses the bank's daily snapshot where there is one, otherwise the
--                    balance reconstructed from transactions. NULL for future dates.
-- ahead_of_schedule: scheduled - actual. Positive = owing less than planned.
CREATE OR REPLACE VIEW v_mortgage_actual_vs_schedule
COMMENT 'Gold: rolling mortgage scheduled vs actual balance by day'
AS
WITH today AS (
  SELECT to_date(from_utc_timestamp(current_timestamp(), 'Pacific/Auckland')) AS today_nz
),
loan_days AS (
  SELECT
    mp.loan_name,
    mp.account_name,
    mp.principal,
    explode(sequence(mp.start_date, max(s.payment_date), INTERVAL 1 DAY)) AS balance_date
  FROM mortgage_params AS mp
  JOIN v_mortgage_schedule AS s
    ON s.loan_name = mp.loan_name
  GROUP BY mp.loan_name, mp.account_name, mp.principal, mp.start_date
),
scheduled AS (
  SELECT
    d.loan_name,
    d.account_name,
    d.balance_date,
    coalesce(max_by(s.closing_balance, s.payment_date), d.principal) AS scheduled_balance
  FROM loan_days AS d
  LEFT JOIN v_mortgage_schedule AS s
    ON s.loan_name = d.loan_name AND s.payment_date <= d.balance_date
  GROUP BY d.loan_name, d.account_name, d.balance_date, d.principal
),
actual AS (
  SELECT
    a.name AS account_name,
    h.balance_date,
    -coalesce(snap.balance_current, h.closing_balance) AS actual_balance,
    CASE WHEN snap.balance_current IS NOT NULL THEN 'bank snapshot' ELSE 'reconstructed' END AS actual_source
  FROM v_account_balance_history AS h
  JOIN accounts AS a
    ON a.account_id = h.account_id
  LEFT JOIN account_balance_daily AS snap
    ON snap.account_id = h.account_id AND snap.snapshot_date = h.balance_date
)
SELECT
  sc.loan_name,
  sc.balance_date,
  sc.scheduled_balance,
  CASE WHEN sc.balance_date <= t.today_nz THEN ac.actual_balance END                          AS actual_balance,
  CASE WHEN sc.balance_date <= t.today_nz THEN ac.actual_source END                           AS actual_source,
  CASE WHEN sc.balance_date <= t.today_nz THEN sc.scheduled_balance - ac.actual_balance END   AS ahead_of_schedule
FROM scheduled AS sc
CROSS JOIN today AS t
LEFT JOIN actual AS ac
  ON ac.account_name = sc.account_name AND ac.balance_date = sc.balance_date;
