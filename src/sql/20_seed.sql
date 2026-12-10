-- Databricks notebook source
-- Seed tables: loaded from CSVs in the volume <catalog>.<schema>.seed (uploaded from local seed/, not in git).
-- Each table mirrors its CSV exactly: MERGE inserts/updates rows and deletes rows no longer in the file.
-- Upload:  databricks fs cp seed/<name>.csv dbfs:/Volumes/<catalog>/<schema>/seed/ --overwrite --profile Finsight
-- Parameters: catalog, schema

USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:schema);

CREATE VOLUME IF NOT EXISTS seed COMMENT 'Seed CSVs with real values, uploaded from local seed/ (not in git)';

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS budget_lines (
  budget_line     STRING        NOT NULL,
  monthly_amount  DECIMAL(14,2) NOT NULL COMMENT 'NZD per month',
  line_type       STRING        NOT NULL COMMENT 'expense, income, or surplus (Rolling Mortgage: actual = income - expenses)',
  scenario        INT           NOT NULL,
  valid_to        DATE                   COMMENT 'Last month the line applies (NULL = ongoing), e.g. Solar ends 2027-06-30'
) COMMENT 'Seed: monthly budget per line and scenario (from spreadsheet "Current" tab)';

CREATE TABLE IF NOT EXISTS mortgage_params (
  loan_name           STRING        NOT NULL,
  account_name        STRING        NOT NULL COMMENT 'Akahu account name holding the actual balance',
  principal           DECIMAL(14,2) NOT NULL,
  annual_rate         DECIMAL(9,6)  NOT NULL COMMENT 'e.g. 0.057 = 5.7% p.a.',
  payment             DECIMAL(14,2) NOT NULL COMMENT 'Payment per period',
  periods_per_year    INT           NOT NULL COMMENT '26 = fortnightly, 52 = weekly, 12 = monthly',
  first_payment_date  DATE          NOT NULL,
  start_date          DATE          NOT NULL COMMENT 'Drawdown date: actual vs schedule starts here'
) COMMENT 'Seed: amortisation parameters per loan (from spreadsheet "Mortgage Schedule" tab)';

CREATE TABLE IF NOT EXISTS category_map (
  match_type   STRING NOT NULL COMMENT 'description (case-insensitive LIKE pattern), merchant or nzfcc_category (case-insensitive exact)',
  pattern      STRING NOT NULL,
  budget_line  STRING NOT NULL COMMENT 'A budget_lines.budget_line, or (exclude) for transfers and one-offs',
  priority     INT    NOT NULL COMMENT 'Lowest wins when several rules match a transaction',
  note         STRING
) COMMENT 'Seed: rules mapping transactions to budget lines';

-- COMMAND ----------

MERGE INTO budget_lines AS t
USING (
  SELECT budget_line, monthly_amount, line_type, scenario, valid_to
  FROM read_files(
    '/Volumes/' || :catalog || '/' || :schema || '/seed/budget_lines.csv',
    format => 'csv', header => true,
    schema => 'budget_line STRING, monthly_amount DECIMAL(14,2), line_type STRING, scenario INT, valid_to DATE'
  )
) AS s
  ON t.budget_line = s.budget_line AND t.scenario = s.scenario
WHEN MATCHED AND NOT (t.monthly_amount <=> s.monthly_amount AND t.line_type <=> s.line_type AND t.valid_to <=> s.valid_to) THEN
  UPDATE SET t.monthly_amount = s.monthly_amount, t.line_type = s.line_type, t.valid_to = s.valid_to
WHEN NOT MATCHED THEN
  INSERT (budget_line, monthly_amount, line_type, scenario, valid_to)
  VALUES (s.budget_line, s.monthly_amount, s.line_type, s.scenario, s.valid_to)
WHEN NOT MATCHED BY SOURCE THEN DELETE;

-- COMMAND ----------

MERGE INTO mortgage_params AS t
USING (
  SELECT loan_name, account_name, principal, annual_rate, payment, periods_per_year, first_payment_date, start_date
  FROM read_files(
    '/Volumes/' || :catalog || '/' || :schema || '/seed/mortgage_params.csv',
    format => 'csv', header => true,
    schema => 'loan_name STRING, account_name STRING, principal DECIMAL(14,2), annual_rate DECIMAL(9,6), payment DECIMAL(14,2), periods_per_year INT, first_payment_date DATE, start_date DATE'
  )
) AS s
  ON t.loan_name = s.loan_name
WHEN MATCHED AND NOT (t.account_name <=> s.account_name AND t.principal <=> s.principal AND t.annual_rate <=> s.annual_rate
                      AND t.payment <=> s.payment AND t.periods_per_year <=> s.periods_per_year
                      AND t.first_payment_date <=> s.first_payment_date AND t.start_date <=> s.start_date) THEN
  UPDATE SET t.account_name = s.account_name, t.principal = s.principal, t.annual_rate = s.annual_rate,
             t.payment = s.payment, t.periods_per_year = s.periods_per_year, t.first_payment_date = s.first_payment_date,
             t.start_date = s.start_date
WHEN NOT MATCHED THEN
  INSERT (loan_name, account_name, principal, annual_rate, payment, periods_per_year, first_payment_date, start_date)
  VALUES (s.loan_name, s.account_name, s.principal, s.annual_rate, s.payment, s.periods_per_year, s.first_payment_date, s.start_date)
WHEN NOT MATCHED BY SOURCE THEN DELETE;

-- COMMAND ----------

MERGE INTO category_map AS t
USING (
  SELECT match_type, pattern, budget_line, priority, note
  FROM read_files(
    '/Volumes/' || :catalog || '/' || :schema || '/seed/category_map.csv',
    format => 'csv', header => true,
    schema => 'match_type STRING, pattern STRING, budget_line STRING, priority INT, note STRING'
  )
) AS s
  ON t.match_type = s.match_type AND t.pattern = s.pattern
WHEN MATCHED AND NOT (t.budget_line <=> s.budget_line AND t.priority <=> s.priority AND t.note <=> s.note) THEN
  UPDATE SET t.budget_line = s.budget_line, t.priority = s.priority, t.note = s.note
WHEN NOT MATCHED THEN
  INSERT (match_type, pattern, budget_line, priority, note)
  VALUES (s.match_type, s.pattern, s.budget_line, s.priority, s.note)
WHEN NOT MATCHED BY SOURCE THEN DELETE;
