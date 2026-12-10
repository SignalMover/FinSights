# Finsight — Personal Finance App

Pulls NZ bank transactions from **Akahu** into Databricks. Tracks spending against a monthly budget, and a rolling mortgage balance against its amortisation schedule.

See [CLAUDE.md](CLAUDE.md) for the design and conventions. Keep your own specifics (accounts, real figures) in a git-ignored `CLAUDE.local.md`, which Claude Code also reads.

## Layout

| Path | Contents |
|---|---|
| `databricks.yml` | Asset Bundle definition (variables `catalog`, `schema`, `secret_scope`) |
| `resources/` | Bundle resources: `finsight_daily` job, `finsight_seed` job, dashboard |
| `src/notebooks/` | Python notebooks (Akahu API ingest only) |
| `src/sql/` | SQL: DDL, silver MERGEs, seed loads, gold views |
| `seed/` | `*.example.csv` committed with dummy values; real `*.csv` files are git-ignored |
| `dashboards/` | AI/BI dashboard (`finsight.lvdash.json`) |

## One-off setup (Mac)

```zsh
brew install databricks
databricks auth login --host <workspace-url> --profile Finsight
```

The bundle's `dev` target uses the `Finsight` profile explicitly (never the CLI default).

### Akahu: connect your bank and get tokens

1. Sign in at https://my.akahu.nz and connect your bank.
2. Go to https://my.akahu.nz/developers and create a **Personal App**.
3. Share the accounts you want to track with that app. The rolling mortgage account (Akahu type `LOAN`) **must** be included: the ingest fails on purpose if no `LOAN` account comes through with a balance.
4. Copy the two tokens: the **App ID token** (`app_token_…`) and the **User access token** (`user_token_…`).

### Akahu tokens → Databricks secret scope

```zsh
databricks secrets create-scope akahu --profile Finsight
databricks secrets put-secret akahu app_token  --profile Finsight   # paste when prompted
databricks secrets put-secret akahu user_token --profile Finsight   # paste when prompted
databricks secrets list-secrets akahu --profile Finsight            # shows key names only, never the values
```

Never put tokens on the command line as arguments: they end up in your shell history. Never commit them, print them or log them.

The scope name defaults to `akahu`. To use a different one, set the `secret_scope` bundle variable, e.g. `databricks bundle deploy -t prod --var="secret_scope=my_scope"`, or change its default in `databricks.yml`.

### Replacing a token

If Akahu stops accepting a token (you revoked the app, re-created it, or had to re-authorise the bank connection), the daily job fails with an Akahu HTTP error (the token itself is never shown) and you get the failure email. Put the new value in and re-run:

```zsh
databricks secrets put-secret akahu user_token --profile Finsight   # and/or app_token; paste when prompted
databricks bundle run finsight_daily -t prod
```

### Optional: local copy of the tokens (macOS Keychain)

```zsh
security add-generic-password -s akahu -a app_token  -w   # prompts for the value
security add-generic-password -s akahu -a user_token -w
# read back:
security find-generic-password -s akahu -a user_token -w
```

## First run

The seed tables need their CSVs in the volume before the first job run:

```zsh
databricks schemas create finsight workspace --profile Finsight
databricks volumes create workspace finsight seed MANAGED --profile Finsight
for f in budget_lines mortgage_params category_map; do cp -n seed/$f.example.csv seed/$f.csv; done   # then edit with real values
```

Upload them (see Seed data below), then deploy and run. On the first run the ingest backfills from `backfill_start` (default 2026-01-01; a widget in `src/notebooks/01_ingest_akahu.py`).

## Deploy and run

There are two targets, both in the personal Finsight workspace:

| Target | Use | Job schedule | Names |
|---|---|---|---|
| `dev` (default) | Testing changes | Paused | Prefixed `[dev <user>]` |
| `prod` | The real daily run | 06:00 Pacific/Auckland | `finsight_daily`, dashboard `Finsight` |

```zsh
databricks bundle validate -t dev
databricks bundle deploy   -t dev && databricks bundle run finsight_daily -t dev    # test
databricks bundle deploy   -t prod                                                  # release
databricks bundle run finsight_daily -t prod                                        # run now, without waiting for 06:00
```

The job emails the workspace user if it fails. It fails on purpose if Akahu stops returning a balance for the loan account.

## Dashboard

`dashboards/finsight.lvdash.json`, deployed as **Finsight** (prod) and **[dev …] Finsight**. The Month filter offers "This month", "Last month" and earlier months by `yyyy-MM`; Scenario defaults to Scenario 1. If you edit the dashboard in the UI, pull the changes back into git with:

```zsh
databricks bundle generate dashboard --resource finsight --force -t prod
```

## Seed data

Copy each `seed/*.example.csv` to `seed/*.csv` (git-ignored), fill in the real values, then upload to the seed volume. The bundle doesn't sync git-ignored files, so this upload is a separate step:

```zsh
for f in seed/budget_lines.csv seed/mortgage_params.csv seed/category_map.csv; do
  databricks fs cp "$f" dbfs:/Volumes/workspace/finsight/seed/ --overwrite --profile Finsight
done
```

Then load them straight away with the seed-only job (no Akahu call; the dashboard updates when it finishes):

```zsh
databricks bundle run finsight_seed -t prod
```

Otherwise the next 06:00 daily run loads them. Each seed table mirrors its CSV exactly: rows removed from the CSV are deleted from the table. File names must not start with `_` or `.`, because Spark skips those files.
