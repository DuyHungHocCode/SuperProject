-- ==========================================================================
-- Sample CDC table inside FREEPDB1.APPUSER for end-to-end testing.
-- The gvenzl image already created APPUSER and granted basic privileges.
-- ==========================================================================

WHENEVER SQLERROR EXIT SQL.SQLCODE

ALTER SESSION SET CONTAINER = FREEPDB1;

CREATE TABLE APPUSER.VU_AN (
    MA_VU_AN     VARCHAR2(32)  PRIMARY KEY,
    TEN_VU_AN    VARCHAR2(255) NOT NULL,
    TRANG_THAI   VARCHAR2(32)  NOT NULL,
    NGAY_THU_LY  DATE,
    UPDATED_AT   TIMESTAMP DEFAULT SYSTIMESTAMP
);

-- Required so Debezium can mine full row image, not just changed columns.
ALTER TABLE APPUSER.VU_AN ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;

INSERT INTO APPUSER.VU_AN (MA_VU_AN, TEN_VU_AN, TRANG_THAI, NGAY_THU_LY)
VALUES ('VA001', 'Vu an dan su mau 1', 'DANG_XU_LY', DATE '2026-04-01');

INSERT INTO APPUSER.VU_AN (MA_VU_AN, TEN_VU_AN, TRANG_THAI, NGAY_THU_LY)
VALUES ('VA002', 'Vu an hinh su mau 2', 'TIEP_NHAN', DATE '2026-04-15');

COMMIT;

EXIT
