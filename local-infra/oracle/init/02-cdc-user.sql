-- ==========================================================================
-- Create a Debezium-ready common (C##) CDC user with LOGMINING privileges.
-- Reference: https://debezium.io/documentation/reference/stable/connectors/oracle.html#setting-up-oracle
-- ==========================================================================

WHENEVER SQLERROR EXIT SQL.SQLCODE

-- Run against CDB$ROOT.
ALTER SESSION SET CONTAINER = CDB$ROOT;

-- Dedicated tablespace for the LogMiner user inside the CDB.
CREATE TABLESPACE logminer_tbs
  DATAFILE '/opt/oracle/oradata/FREE/logminer_tbs.dbf'
  SIZE 25M REUSE AUTOEXTEND ON MAXSIZE UNLIMITED;

-- Same tablespace must exist in each PDB the connector touches.
ALTER SESSION SET CONTAINER = FREEPDB1;
CREATE TABLESPACE logminer_tbs
  DATAFILE '/opt/oracle/oradata/FREE/FREEPDB1/logminer_tbs.dbf'
  SIZE 25M REUSE AUTOEXTEND ON MAXSIZE UNLIMITED;

ALTER SESSION SET CONTAINER = CDB$ROOT;

-- Common user (must be C## in CDB).
CREATE USER C##CDCUSER IDENTIFIED BY "cdc_local_2026"
  DEFAULT TABLESPACE logminer_tbs
  QUOTA UNLIMITED ON logminer_tbs
  CONTAINER=ALL;

GRANT CREATE SESSION                         TO C##CDCUSER CONTAINER=ALL;
GRANT SET CONTAINER                          TO C##CDCUSER CONTAINER=ALL;
GRANT SELECT ON V_$DATABASE                  TO C##CDCUSER CONTAINER=ALL;
GRANT FLASHBACK ANY TABLE                    TO C##CDCUSER CONTAINER=ALL;
GRANT SELECT ANY TABLE                       TO C##CDCUSER CONTAINER=ALL;
GRANT SELECT_CATALOG_ROLE                    TO C##CDCUSER CONTAINER=ALL;
GRANT EXECUTE_CATALOG_ROLE                   TO C##CDCUSER CONTAINER=ALL;
GRANT SELECT ANY TRANSACTION                 TO C##CDCUSER CONTAINER=ALL;
GRANT LOGMINING                              TO C##CDCUSER CONTAINER=ALL;

GRANT CREATE TABLE                           TO C##CDCUSER CONTAINER=ALL;
GRANT LOCK ANY TABLE                         TO C##CDCUSER CONTAINER=ALL;
GRANT CREATE SEQUENCE                        TO C##CDCUSER CONTAINER=ALL;

GRANT EXECUTE ON DBMS_LOGMNR                 TO C##CDCUSER CONTAINER=ALL;
GRANT EXECUTE ON DBMS_LOGMNR_D               TO C##CDCUSER CONTAINER=ALL;

GRANT SELECT ON V_$LOG                       TO C##CDCUSER CONTAINER=ALL;
GRANT SELECT ON V_$LOG_HISTORY               TO C##CDCUSER CONTAINER=ALL;
GRANT SELECT ON V_$LOGMNR_LOGS               TO C##CDCUSER CONTAINER=ALL;
GRANT SELECT ON V_$LOGMNR_CONTENTS           TO C##CDCUSER CONTAINER=ALL;
GRANT SELECT ON V_$LOGMNR_PARAMETERS         TO C##CDCUSER CONTAINER=ALL;
GRANT SELECT ON V_$LOGFILE                   TO C##CDCUSER CONTAINER=ALL;
GRANT SELECT ON V_$ARCHIVED_LOG              TO C##CDCUSER CONTAINER=ALL;
GRANT SELECT ON V_$ARCHIVE_DEST_STATUS       TO C##CDCUSER CONTAINER=ALL;
GRANT SELECT ON V_$TRANSACTION               TO C##CDCUSER CONTAINER=ALL;

EXIT
