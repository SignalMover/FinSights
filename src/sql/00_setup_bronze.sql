-- Databricks notebook source
-- Bronze setup: schema + raw landing tables for Akahu.
-- Parameters (job parameters / notebook widgets): catalog, schema

CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.' || :schema);

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:schema);

-- COMMAND ----------

-- Settled transactions: one row per Akahu _id, latest payload wins (MERGE in ingest notebook).
CREATE TABLE IF NOT EXISTS akahu_transactions_raw (
  txn_id        STRING    NOT NULL COMMENT 'Akahu transaction _id',
  raw_json      STRING    NOT NULL COMMENT 'Transaction object exactly as returned by GET /transactions',
  _ingested_at  TIMESTAMP NOT NULL
) COMMENT 'Bronze: raw Akahu settled transactions';

-- COMMAND ----------

-- Pending transactions have no stable _id in Akahu, so this table is a snapshot:
-- each run replaces it with whatever is currently pending.
CREATE TABLE IF NOT EXISTS akahu_pending_transactions_raw (
  raw_json      STRING    NOT NULL COMMENT 'Pending transaction object as returned by GET /transactions/pending',
  _ingested_at  TIMESTAMP NOT NULL
) COMMENT 'Bronze: snapshot of Akahu pending transactions (replaced each run)';

-- COMMAND ----------

-- Accounts: one row per Akahu account _id, latest payload (incl. balance) wins.
CREATE TABLE IF NOT EXISTS akahu_accounts_raw (
  account_id    STRING    NOT NULL COMMENT 'Akahu account _id',
  raw_json      STRING    NOT NULL COMMENT 'Account object as returned by GET /accounts',
  _ingested_at  TIMESTAMP NOT NULL
) COMMENT 'Bronze: raw Akahu accounts (latest snapshot)';
