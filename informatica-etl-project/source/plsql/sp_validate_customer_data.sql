-- =====================================================
-- Stored Procedure: sp_validate_customer_data
-- Purpose: Comprehensive customer data validation
-- =====================================================

CREATE OR REPLACE PROCEDURE sp_validate_customer_data(
    p_batch_id          IN NUMBER,
    p_error_threshold   IN NUMBER DEFAULT 5,
    p_status            OUT VARCHAR2,
    p_total_records     OUT NUMBER,
    p_error_count       OUT NUMBER,
    p_error_rate        OUT NUMBER
) AS
    v_error_count       NUMBER := 0;
    v_total_count       NUMBER := 0;
    v_error_rate        NUMBER;
    v_check_count       NUMBER;
    
BEGIN
    DBMS_OUTPUT.PUT_LINE('==============================================');
    DBMS_OUTPUT.PUT_LINE('Starting Customer Data Validation');
    DBMS_OUTPUT.PUT_LINE('==============================================');
    DBMS_OUTPUT.PUT_LINE('Batch ID: ' || p_batch_id);
    DBMS_OUTPUT.PUT_LINE('Error Threshold: ' || p_error_threshold || '%');
    
    -- Get total record count
    SELECT COUNT(*) INTO v_total_count
    FROM stg_customers
    WHERE batch_id = p_batch_id;
    
    DBMS_OUTPUT.PUT_LINE('Total Records: ' || v_total_count);
    
    IF v_total_count = 0 THEN
        RAISE_APPLICATION_ERROR(-20001, 'No records found for batch ID: ' || p_batch_id);
    END IF;
    
    -- Check 1: Email format validation
    DBMS_OUTPUT.PUT_LINE('Running Check 1: Email Format Validation...');
    INSERT INTO dq_validation_errors (
        error_id,
        batch_id,
        table_name,
        column_name,
        error_type,
        record_id,
        error_message,
        created_date
    )
    SELECT 
        seq_dq_error.NEXTVAL,
        p_batch_id,
        'STG_CUSTOMERS',
        'EMAIL',
        'INVALID_FORMAT',
        customer_id,
        'Invalid email format: ' || email,
        SYSDATE
    FROM stg_customers
    WHERE batch_id = p_batch_id
    AND email IS NOT NULL
    AND NOT REGEXP_LIKE(email, '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}$');
    
    v_check_count := SQL%ROWCOUNT;
    v_error_count := v_error_count + v_check_count;
    DBMS_OUTPUT.PUT_LINE('  - Invalid emails found: ' || v_check_count);
    
    -- Check 2: Phone number validation
    DBMS_OUTPUT.PUT_LINE('Running Check 2: Phone Number Validation...');
    INSERT INTO dq_validation_errors (
        error_id,
        batch_id,
        table_name,
        column_name,
        error_type,
        record_id,
        error_message,
        created_date
    )
    SELECT 
        seq_dq_error.NEXTVAL,
        p_batch_id,
        'STG_CUSTOMERS',
        'PHONE',
        'INVALID_FORMAT',
        customer_id,
        'Invalid phone format: ' || phone,
        SYSDATE
    FROM stg_customers
    WHERE batch_id = p_batch_id
    AND phone IS NOT NULL
    AND NOT REGEXP_LIKE(REGEXP_REPLACE(phone, '[^0-9]', ''), '^[0-9]{10,15}$');
    
    v_check_count := SQL%ROWCOUNT;
    v_error_count := v_error_count + v_check_count;
    DBMS_OUTPUT.PUT_LINE('  - Invalid phones found: ' || v_check_count);
    
    -- Check 3: Mandatory fields
    DBMS_OUTPUT.PUT_LINE('Running Check 3: Mandatory Fields Validation...');
    INSERT INTO dq_validation_errors (
        error_id,
        batch_id,
        table_name,
        column_name,
        error_type,
        record_id,
        error_message,
        created_date
    )
    SELECT 
        seq_dq_error.NEXTVAL,
        p_batch_id,
        'STG_CUSTOMERS',
        'MANDATORY_FIELDS',
        'NULL_VALUE',
        customer_id,
        'Missing mandatory fields: ' || 
        CASE WHEN first_name IS NULL THEN 'FIRST_NAME ' ELSE '' END ||
        CASE WHEN last_name IS NULL THEN 'LAST_NAME ' ELSE '' END ||
        CASE WHEN email IS NULL THEN 'EMAIL ' ELSE '' END,
        SYSDATE
    FROM stg_customers
    WHERE batch_id = p_batch_id
    AND (first_name IS NULL OR last_name IS NULL OR email IS NULL);
    
    v_check_count := SQL%ROWCOUNT;
    v_error_count := v_error_count + v_check_count;
    DBMS_OUTPUT.PUT_LINE('  - Missing mandatory fields: ' || v_check_count);
    
    -- Check 4: Duplicate detection
    DBMS_OUTPUT.PUT_LINE('Running Check 4: Duplicate Email Detection...');
    INSERT INTO dq_validation_errors (
        error_id,
        batch_id,
        table_name,
        column_name,
        error_type,
        record_id,
        error_message,
        created_date
    )
    SELECT 
        seq_dq_error.NEXTVAL,
        p_batch_id,
        'STG_CUSTOMERS',
        'EMAIL',
        'DUPLICATE',
        MIN(customer_id),
        'Duplicate email: ' || email || ' (Count: ' || COUNT(*) || ')',
        SYSDATE
    FROM stg_customers
    WHERE batch_id = p_batch_id
    AND email IS NOT NULL
    GROUP BY email
    HAVING COUNT(*) > 1;
    
    v_check_count := SQL%ROWCOUNT;
    v_error_count := v_error_count + v_check_count;
    DBMS_OUTPUT.PUT_LINE('  - Duplicate emails found: ' || v_check_count);
    
    -- Check 5: Date range validation
    DBMS_OUTPUT.PUT_LINE('Running Check 5: Birth Date Range Validation...');
    INSERT INTO dq_validation_errors (
        error_id,
        batch_id,
        table_name,
        column_name,
        error_type,
        record_id,
        error_message,
        created_date
    )
    SELECT 
        seq_dq_error.NEXTVAL,
        p_batch_id,
        'STG_CUSTOMERS',
        'BIRTH_DATE',
        'INVALID_RANGE',
        customer_id,
        'Invalid birth date: ' || TO_CHAR(birth_date, 'YYYY-MM-DD') ||
        ' (must be between 1900-01-01 and today)',
        SYSDATE
    FROM stg_customers
    WHERE batch_id = p_batch_id
    AND birth_date IS NOT NULL
    AND (birth_date > SYSDATE OR birth_date < DATE '1900-01-01');
    
    v_check_count := SQL%ROWCOUNT;
    v_error_count := v_error_count + v_check_count;
    DBMS_OUTPUT.PUT_LINE('  - Invalid birth dates found: ' || v_check_count);
    
    -- Check 6: State code validation
    DBMS_OUTPUT.PUT_LINE('Running Check 6: State Code Validation...');
    INSERT INTO dq_validation_errors (
        error_id,
        batch_id,
        table_name,
        column_name,
        error_type,
        record_id,
        error_message,
        created_date
    )
    SELECT 
        seq_dq_error.NEXTVAL,
        p_batch_id,
        'STG_CUSTOMERS',
        'STATE',
        'INVALID_VALUE',
        customer_id,
        'Invalid state code: ' || state || ' (must be 2 characters)',
        SYSDATE
    FROM stg_customers
    WHERE batch_id = p_batch_id
    AND state IS NOT NULL
    AND LENGTH(state) != 2;
    
    v_check_count := SQL%ROWCOUNT;
    v_error_count := v_error_count + v_check_count;
    DBMS_OUTPUT.PUT_LINE('  - Invalid state codes found: ' || v_check_count);
    
    COMMIT;
    
    -- Calculate error rate
    v_error_rate := ROUND((v_error_count / NULLIF(v_total_count, 0)) * 100, 2);
    
    -- Set output parameters
    p_total_records := v_total_count;
    p_error_count := v_error_count;
    p_error_rate := v_error_rate;
    
    DBMS_OUTPUT.PUT_LINE('==============================================');
    DBMS_OUTPUT.PUT_LINE('Validation Summary');
    DBMS_OUTPUT.PUT_LINE('==============================================');
    DBMS_OUTPUT.PUT_LINE('Total Records: ' || v_total_count);
    DBMS_OUTPUT.PUT_LINE('Total Errors: ' || v_error_count);
    DBMS_OUTPUT.PUT_LINE('Error Rate: ' || v_error_rate || '%');
    DBMS_OUTPUT.PUT_LINE('Threshold: ' || p_error_threshold || '%');
    
    -- Check if error rate exceeds threshold
    IF v_error_rate > p_error_threshold THEN
        p_status := 'FAILED';
        DBMS_OUTPUT.PUT_LINE('Status: FAILED - Error rate exceeds threshold');
        RAISE_APPLICATION_ERROR(-20002, 
            'Data quality check failed. Error rate ' || v_error_rate || 
            '% exceeds threshold ' || p_error_threshold || '%');
    ELSE
        p_status := 'SUCCESS';
        DBMS_OUTPUT.PUT_LINE('Status: SUCCESS - Error rate within threshold');
    END IF;
    
EXCEPTION
    WHEN OTHERS THEN
        ROLLBACK;
        p_status := 'ERROR';
        p_total_records := v_total_count;
        p_error_count := v_error_count;
        p_error_rate := v_error_rate;
        
        DBMS_OUTPUT.PUT_LINE('CRITICAL ERROR: ' || SQLERRM);
        
        -- Log error
        INSERT INTO etl_error_log (
            error_id,
            error_date,
            process_name,
            error_message,
            error_stack,
            created_date
        ) VALUES (
            seq_etl_error.NEXTVAL,
            SYSDATE,
            'sp_validate_customer_data',
            SUBSTR(SQLERRM, 1, 4000),
            SUBSTR(DBMS_UTILITY.FORMAT_ERROR_BACKTRACE, 1, 4000),
            SYSDATE
        );
        COMMIT;
        
        RAISE;
END sp_validate_customer_data;
/
