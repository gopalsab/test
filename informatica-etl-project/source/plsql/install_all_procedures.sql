-- =====================================================
-- Installation Script: Install All Stored Procedures
-- Purpose: Install all PL/SQL objects in correct order
-- =====================================================

SET SERVEROUTPUT ON SIZE UNLIMITED
SET ECHO ON
SET FEEDBACK ON
SET TIMING ON

SPOOL install_procedures.log

PROMPT ======================================================
PROMPT Installing PL/SQL Objects for Informatica ETL Project
PROMPT ======================================================
PROMPT Installation started at: 
SELECT TO_CHAR(SYSDATE, 'YYYY-MM-DD HH24:MI:SS') FROM DUAL;
PROMPT ======================================================

PROMPT
PROMPT Step 1: Installing Functions...
PROMPT ======================================================

PROMPT Installing fn_get_customer_segment...
@@fn_get_customer_segment.sql
SHOW ERRORS FUNCTION fn_get_customer_segment

PROMPT Installing fn_calculate_risk_score...
@@fn_calculate_risk_score.sql
SHOW ERRORS FUNCTION fn_calculate_risk_score

PROMPT
PROMPT Step 2: Installing Stored Procedures...
PROMPT ======================================================

PROMPT Installing sp_calculate_customer_metrics...
@@sp_calculate_customer_metrics.sql
SHOW ERRORS PROCEDURE sp_calculate_customer_metrics

PROMPT Installing sp_aggregate_product_sales...
@@sp_aggregate_product_sales.sql
SHOW ERRORS PROCEDURE sp_aggregate_product_sales

PROMPT Installing sp_validate_customer_data...
@@sp_validate_customer_data.sql
SHOW ERRORS PROCEDURE sp_validate_customer_data

PROMPT Installing sp_cleanse_address_data...
@@sp_cleanse_address_data.sql
SHOW ERRORS PROCEDURE sp_cleanse_address_data

PROMPT Installing sp_check_referential_integrity...
@@sp_check_referential_integrity.sql
SHOW ERRORS PROCEDURE sp_check_referential_integrity

PROMPT
PROMPT Step 3: Verifying Installation...
PROMPT ======================================================

PROMPT Checking installed functions...
SELECT object_name, object_type, status
FROM user_objects
WHERE object_type = 'FUNCTION'
AND object_name IN (
    'FN_GET_CUSTOMER_SEGMENT',
    'FN_CALCULATE_RISK_SCORE'
)
ORDER BY object_name;

PROMPT
PROMPT Checking installed procedures...
SELECT object_name, object_type, status
FROM user_objects
WHERE object_type = 'PROCEDURE'
AND object_name IN (
    'SP_CALCULATE_CUSTOMER_METRICS',
    'SP_AGGREGATE_PRODUCT_SALES',
    'SP_VALIDATE_CUSTOMER_DATA',
    'SP_CLEANSE_ADDRESS_DATA',
    'SP_CHECK_REFERENTIAL_INTEGRITY'
)
ORDER BY object_name;

PROMPT
PROMPT ======================================================
PROMPT Installation Summary
PROMPT ======================================================

SELECT 
    object_type,
    COUNT(*) as total_objects,
    SUM(CASE WHEN status = 'VALID' THEN 1 ELSE 0 END) as valid_objects,
    SUM(CASE WHEN status = 'INVALID' THEN 1 ELSE 0 END) as invalid_objects
FROM user_objects
WHERE object_name IN (
    'FN_GET_CUSTOMER_SEGMENT',
    'FN_CALCULATE_RISK_SCORE',
    'SP_CALCULATE_CUSTOMER_METRICS',
    'SP_AGGREGATE_PRODUCT_SALES',
    'SP_VALIDATE_CUSTOMER_DATA',
    'SP_CLEANSE_ADDRESS_DATA',
    'SP_CHECK_REFERENTIAL_INTEGRITY'
)
GROUP BY object_type
ORDER BY object_type;

PROMPT
PROMPT Installation completed at: 
SELECT TO_CHAR(SYSDATE, 'YYYY-MM-DD HH24:MI:SS') FROM DUAL;
PROMPT ======================================================

SPOOL OFF

-- Grant execute permissions (adjust as needed)
-- GRANT EXECUTE ON fn_get_customer_segment TO informatica_user;
-- GRANT EXECUTE ON fn_calculate_risk_score TO informatica_user;
-- GRANT EXECUTE ON sp_calculate_customer_metrics TO informatica_user;
-- GRANT EXECUTE ON sp_aggregate_product_sales TO informatica_user;
-- GRANT EXECUTE ON sp_validate_customer_data TO informatica_user;
-- GRANT EXECUTE ON sp_cleanse_address_data TO informatica_user;
-- GRANT EXECUTE ON sp_check_referential_integrity TO informatica_user;
