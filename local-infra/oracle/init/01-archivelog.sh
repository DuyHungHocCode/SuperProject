#!/usr/bin/env bash
# Enable ARCHIVELOG mode on the CDB. Required for Debezium Oracle (LogMiner).
# This runs as `oracle` inside the gvenzl/oracle-free image; it bounces the
# database through MOUNT state to flip the archivelog flag, then reopens it.
set -euo pipefail

echo "[init] Enabling ARCHIVELOG mode on CDB..."

sqlplus -s / as sysdba <<'SQL'
WHENEVER SQLERROR EXIT SQL.SQLCODE
SET ECHO ON

-- Cleanly bounce CDB into MOUNT to flip archivelog.
SHUTDOWN IMMEDIATE;
STARTUP MOUNT;
ALTER DATABASE ARCHIVELOG;
ALTER DATABASE OPEN;

-- Database-wide minimal supplemental logging (required by LogMiner).
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;

-- Reopen the seeded PDB so init scripts that follow can run against it.
ALTER PLUGGABLE DATABASE ALL OPEN;
ALTER PLUGGABLE DATABASE ALL SAVE STATE;

-- Sanity: must report ARCHIVELOG.
SELECT log_mode FROM v$database;
SQL

echo "[init] ARCHIVELOG enabled."
