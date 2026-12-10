# Finsight — Personal Finance App

Personal app that ingests NZ bank transactions via **Akahu**, tracks spending against a monthly budget, and tracks a **rolling (revolving) mortgage** balance against its amortisation schedule. Single user. Not a production/multi-user product.

Personal specifics (accounts, real budget figures, mapping decisions) are in `CLAUDE.local.md`, which is git-ignored. Read it if present; never copy its contents into tracked files.

## Conventions
- **Databricks SQL first.** Python only where SQL can't do it (the Akahu API call). All transforms, calcs and dashboard queries in SQL.
- NZ English, NZD, metric, dates `yyyy-MM-dd`, timezone `Pacific/Auckland` (Akahu timestamps are UTC — convert).
- Idempotent loads (`MERGE INTO`), never blind `INSERT`. Re-running any job must not duplicate data.
- Keep it simple and working over clever. Test every query before committing.
- Dev machine is a Mac (zsh, Homebrew). Prefer Mac-friendly instructions.

## Security and privacy (non-negotiable)
- Akahu tokens grant read access to bank data. **Never** hard-code, log, print, or commit them.
- Databricks: store in a secret scope `akahu` (keys `app_token`, `user_token`); read with `dbutils.secrets.get`.
- Local: `.env` (git-ignored) or macOS Keychain (`security find-generic-password -s akahu -a user_token -w`).
- `.gitignore` must include `.env`, `*.xlsx`, `data/`, `.databricks/`, `seed/*.csv` (except `*.example.csv`), `CLAUDE.local.md`.
- The repo is shared: never commit real transaction data, account numbers, names, addresses, employers, workspace URLs or real budget figures — not in code, comments, example files or commit messages.

## Architecture
```
Akahu API ──(Python notebook, daily job)──▶ bronze (raw JSON)
                                              │ SQL MERGE
                                              ▼
                                        silver (clean txns, accounts, balances)
                                              │ SQL
                                              ▼
            seed tables (budget, mortgage, category map) ─▶ gold views ─▶ AI/BI dashboard
```
- Platform: Databricks (Free Edition is fine — serverless only).
- Deployed with a **Databricks Asset Bundle** (`databricks.yml`): targets `dev` (schedule paused, `[dev …]` names) and `prod` (06:00 Pacific/Auckland daily). CLI profile `Finsight`.
- Catalog/schema: `workspace.finsight` (bundle variables `catalog`, `schema`).
- Jobs: `finsight_daily` (full pipeline) and `finsight_seed` (manual; reloads seed tables only).

## Akahu
- Personal app: tokens from https://my.akahu.nz/developers. Docs: https://developers.akahu.nz
- Headers: `Authorization: Bearer {user_token}`, `X-Akahu-Id: {app_token}`. Base URL `https://api.akahu.io/v1`.
- Endpoints: `GET /accounts`, `GET /transactions?start=&end=` (paginated — follow `cursor.next` until null; `start` is exclusive), `GET /transactions/pending`.
- Incremental: pull from `max(date) - 7 days` to catch late-settling txns; MERGE on `_id`. Pending txns have no `_id`: bronze keeps a replaced snapshot.
- Use Akahu's enriched `category` (NZFCC) and `merchant` fields for categorising.
- Rolling mortgage: the loan account (type `LOAN`) must come through with a balance. If it doesn't, the ingest fails on purpose — flag it, don't fake it.

## Tables
| Layer | Table | Notes |
|---|---|---|
| bronze | `akahu_transactions_raw`, `akahu_accounts_raw`, `akahu_pending_transactions_raw` | raw JSON string + `_ingested_at` |
| silver | `transactions` | `txn_id, account_id, txn_date (NZ), amount, balance_after, description, merchant, nzfcc_group, nzfcc_category, txn_type, is_pending` |
| silver | `accounts` | `account_id, name, type, bank, balance_current, balance_available` (loan owing is negative) |
| silver | `account_balance_daily` | one bank balance snapshot per account per NZ day (MERGE) |
| silver | `v_account_balance_history` | daily closing balance reconstructed from transactions (opening balance + cumulative sum) |
| seed | `budget_lines` | `budget_line, monthly_amount, line_type ('expense'/'income'/'surplus'), scenario, valid_to` |
| seed | `category_map` | `match_type (description LIKE / merchant / nzfcc_category), pattern, budget_line, priority, note`; lowest priority wins; `(exclude)` = transfers/one-offs |
| seed | `mortgage_params` | `loan_name, account_name, principal, annual_rate, payment, periods_per_year, first_payment_date, start_date` |
| gold | `fn_amortisation_schedule`, `v_mortgage_schedule` | closed-form schedule (see below) |
| gold | `v_mortgage_actual_vs_schedule` | schedule vs actual owing by day from `start_date`; snapshot where present, else reconstructed |
| gold | `v_transactions_categorised`, `v_uncategorised_transactions` | each txn with its budget line and matching rule |
| gold | `v_budget_vs_actual_monthly` | per scenario, month and line: budget, actual, variance (+ = favourable), % used |
| gold | `v_cashflow_monthly` | income, expenses, remaining, % remaining (actual and budget) |

The `surplus` line (the rolling mortgage) has no spending of its own: actual = income − expenses, i.e. what the month put into the loan.

Seed tables load from CSVs in the volume `<catalog>.<schema>.seed`, uploaded from `seed/` (git-ignored copies with real values; commit `*.example.csv` with dummy values only).

## Mortgage schedule (SQL, no recursion)
Closed-form balance after k payments, with `r = annual_rate / periods_per_year`:
`balance_k = P*(1+r)^k − pmt*((1+r)^k − 1)/r`
Periods via `explode(sequence(...))`; fortnightly dates via `date_add(first_payment_date, 14 * (k-1))`.
**Formula check** (test inputs: 70,000 at 5.7%, 923 fortnightly, first payment 2026-11-30): period 1 interest 153.46, principal 769.54, closing 69,230.46; final payment Mon 2030-02-04; total interest 6,640.99 (sum of rounded period interest).

## Dashboard (Databricks AI/BI, `dashboards/finsight.lvdash.json`)
1. **Line chart:** rolling mortgage — scheduled vs actual balance owing over time. Headline counter: ahead/behind schedule by $.
2. **Bar chart:** budget vs actual by expense line, filtered by Month ("This month" default) and Scenario (Scenario 1 default).
3. **Counters:** income, expenses, remaining, % remaining.
4. **Table:** uncategorised transactions (no `category_map` match) to fix the mapping.

## Commands
- `brew install databricks` · `databricks auth login --host <workspace-url> --profile Finsight`
- `databricks secrets create-scope akahu` · `databricks secrets put-secret akahu user_token`
- `databricks bundle validate` · `databricks bundle deploy -t dev` · `databricks bundle run finsight_daily -t dev`
- Release: `databricks bundle deploy -t prod`. Seed reload: `databricks bundle run finsight_seed -t prod`
