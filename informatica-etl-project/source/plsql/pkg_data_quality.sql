-- =====================================================
-- Package: PKG_DATA_QUALITY
-- Purpose: Data quality checks and cleansing
-- =====================================================

CREATE OR REPLACE PACKAGE PKG_DATA_QUALITY AS
    
    -- Data quality check results
    TYPE t_dq_result IS RECORD (
        check_name      VARCHAR2(100),
        table_name      VARCHAR2(100),
        failed_count    NUMBER,
        total_count     NUMBER,
        pass_rate       NUMBER(5,2),
        check_status    VARCHAR2(20)
    );
    
    TYPE t_dq_results_tab IS TABLE OF t_dq_result;
    
    -- Public procedures
    PROCEDURE validate_customer_data(
        p_batch_id      IN NUMBER,
        p_error_threshold IN NUMBER DEFAULT 5
    );
    
    PROCEDURE cleanse_address_data(
        p_batch_id      IN NUMBER
    );
    
    PROCEDURE check_referential_integrity(
        p_table_name    IN VARCHAR2,
        p_batch_id      IN NUMBER
    );
    
    FUNCTION get_data_quality_score(
        p_table_name    IN VARCHAR2,
        p_batch_id      IN NUMBER
    ) RETURN NUMBER;
    
    PROCEDURE standardize_phone_numbers(
        p_batch_id      IN NUMBER
    );
    
END PKG_DATA_QUALITY;
/

CREATE OR REPLACE PACKAGE BODY PKG_DATA_QUALITY AS

    -- =====================================================
    -- Procedure: validate_customer_data
    -- Purpose: Comprehensive customer data validation
    -- =====================================================
    PROCEDURE validate_customer_data(
        p_batch_id      IN NUMBER,
        p_error_threshold IN NUMBER DEFAULT 5
    ) AS
        v_error_count       NUMBER := 0;
        v_total_count       NUMBER := 0;
        v_error_rate        NUMBER;
    BEGIN
        DBMS_OUTPUT.PUT_LINE('Starting customer data validation for batch: ' || p_batch_id);
        
        -- Get total record count
        SELECT COUNT(*) INTO v_total_count
        FROM stg_customers
        WHERE batch_id = p_batch_id;
        
        -- Check 1: Email format validation
        INSERT INTO dq_validation_errors (
            batch_id, table_name, column_name, error_type,
            record_id, error_message, created_date
        )
        SELECT 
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
        
        v_error_count := v_error_count + SQL%ROWCOUNT;
        
        -- Check 2: Phone number validation
        INSERT INTO dq_validation_errors (
            batch_id, table_name, column_name, error_type,
            record_id, error_message, created_date
        )
        SELECT 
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
        AND NOT REGEXP_LIKE(phone, '^\+?[0-9]{10,15}$');
        
        v_error_count := v_error_count + SQL%ROWCOUNT;
        
        -- Check 3: Mandatory fields
        INSERT INTO dq_validation_errors (
            batch_id, table_name, column_name, error_type,
            record_id, error_message, created_date
        )
        SELECT 
            p_batch_id,
            'STG_CUSTOMERS',
            'MANDATORY_FIELDS',
            'NULL_VALUE',
            customer_id,
            'Missing mandatory field: ' || 
            CASE 
                WHEN first_name IS NULL THEN 'FIRST_NAME '
                ELSE ''
            END ||
            CASE 
                WHEN last_name IS NULL THEN 'LAST_NAME '
                ELSE ''
            END ||
            CASE 
                WHEN email IS NULL THEN 'EMAIL '
                ELSE ''
            END,
            SYSDATE
        FROM stg_customers
        WHERE batch_id = p_batch_id
        AND (first_name IS NULL OR last_name IS NULL OR email IS NULL);
        
        v_error_count := v_error_count + SQL%ROWCOUNT;
        
        -- Check 4: Duplicate detection
        INSERT INTO dq_validation_errors (
            batch_id, table_name, column_name, error_type,
            record_id, error_message, created_date
        )
        SELECT 
            p_batch_id,
            'STG_CUSTOMERS',
            'EMAIL',
            'DUPLICATE',
            MIN(customer_id),
            'Duplicate email found: ' || email || ' (Count: ' || COUNT(*) || ')',
            SYSDATE
        FROM stg_customers
        WHERE batch_id = p_batch_id
        GROUP BY email
        HAVING COUNT(*) > 1;
        
        v_error_count := v_error_count + SQL%ROWCOUNT;
        
        -- Check 5: Date range validation
        INSERT INTO dq_validation_errors (
            batch_id, table_name, column_name, error_type,
            record_id, error_message, created_date
        )
        SELECT 
            p_batch_id,
            'STG_CUSTOMERS',
            'BIRTH_DATE',
            'INVALID_RANGE',
            customer_id,
            'Invalid birth date: ' || TO_CHAR(birth_date, 'YYYY-MM-DD'),
            SYSDATE
        FROM stg_customers
        WHERE batch_id = p_batch_id
        AND (birth_date > SYSDATE OR birth_date < DATE '1900-01-01');
        
        v_error_count := v_error_count + SQL%ROWCOUNT;
        
        COMMIT;
        
        -- Calculate error rate
        v_error_rate := (v_error_count / NULLIF(v_total_count, 0)) * 100;
        
        DBMS_OUTPUT.PUT_LINE('Validation complete:');
        DBMS_OUTPUT.PUT_LINE('Total records: ' || v_total_count);
        DBMS_OUTPUT.PUT_LINE('Total errors: ' || v_error_count);
        DBMS_OUTPUT.PUT_LINE('Error rate: ' || ROUND(v_error_rate, 2) || '%');
        
        -- Raise exception if error rate exceeds threshold
        IF v_error_rate > p_error_threshold THEN
            RAISE_APPLICATION_ERROR(-20001, 
                'Data quality check failed. Error rate ' || ROUND(v_error_rate, 2) || 
                '% exceeds threshold ' || p_error_threshold || '%');
        END IF;
        
    END validate_customer_data;
    
    -- =====================================================
    -- Procedure: cleanse_address_data
    -- Purpose: Standardize and cleanse address information
    -- =====================================================
    PROCEDURE cleanse_address_data(
        p_batch_id      IN NUMBER
    ) AS
        v_updated_count NUMBER := 0;
    BEGIN
        DBMS_OUTPUT.PUT_LINE('Starting address data cleansing...');
        
        -- Standardize state abbreviations
        UPDATE stg_customers
        SET state = CASE UPPER(state)
            WHEN 'CALIFORNIA' THEN 'CA'
            WHEN 'NEW YORK' THEN 'NY'
            WHEN 'TEXAS' THEN 'TX'
            WHEN 'FLORIDA' THEN 'FL'
            WHEN 'ILLINOIS' THEN 'IL'
            ELSE UPPER(state)
        END
        WHERE batch_id = p_batch_id
        AND LENGTH(state) > 2;
        
        v_updated_count := SQL%ROWCOUNT;
        
        -- Standardize street types
        UPDATE stg_customers
        SET address_line1 = REGEXP_REPLACE(
            address_line1,
            '(Street|St\.?|STREET)$',
            'St',
            1, 0, 'i'
        )
        WHERE batch_id = p_batch_id
        AND REGEXP_LIKE(address_line1, '(Street|St\.?|STREET)$', 'i');
        
        v_updated_count := v_updated_count + SQL%ROWCOUNT;
        
        -- Remove extra spaces
        UPDATE stg_customers
        SET address_line1 = REGEXP_REPLACE(address_line1, '\s+', ' '),
            address_line2 = REGEXP_REPLACE(address_line2, '\s+', ' '),
            city = REGEXP_REPLACE(city, '\s+', ' ')
        WHERE batch_id = p_batch_id;
        
        v_updated_count := v_updated_count + SQL%ROWCOUNT;
        
        -- Standardize zip codes (US format)
        UPDATE stg_customers
        SET zip_code = REGEXP_REPLACE(zip_code, '[^0-9-]', '')
        WHERE batch_id = p_batch_id
        AND zip_code IS NOT NULL;
        
        v_updated_count := v_updated_count + SQL%ROWCOUNT;
        
        COMMIT;
        
        DBMS_OUTPUT.PUT_LINE('Address cleansing complete. Records updated: ' || v_updated_count);
        
    END cleanse_address_data;
    
    -- =====================================================
    -- Procedure: check_referential_integrity
    -- Purpose: Validate foreign key relationships
    -- =====================================================
    PROCEDURE check_referential_integrity(
        p_table_name    IN VARCHAR2,
        p_batch_id      IN NUMBER
    ) AS
        v_orphan_count NUMBER := 0;
    BEGIN
        DBMS_OUTPUT.PUT_LINE('Checking referential integrity for: ' || p_table_name);
        
        IF p_table_name = 'STG_ORDERS' THEN
            -- Check customer references
            INSERT INTO dq_validation_errors (
                batch_id, table_name, column_name, error_type,
                record_id, error_message, created_date
            )
            SELECT 
                p_batch_id,
                'STG_ORDERS',
                'CUSTOMER_ID',
                'ORPHAN_RECORD',
                order_id,
                'Customer ID ' || customer_id || ' does not exist',
                SYSDATE
            FROM stg_orders o
            WHERE batch_id = p_batch_id
            AND NOT EXISTS (
                SELECT 1 FROM customers c
                WHERE c.customer_id = o.customer_id
            );
            
            v_orphan_count := SQL%ROWCOUNT;
            
        ELSIF p_table_name = 'STG_ORDER_ITEMS' THEN
            -- Check order references
            INSERT INTO dq_validation_errors (
                batch_id, table_name, column_name, error_type,
                record_id, error_message, created_date
            )
            SELECT 
                p_batch_id,
                'STG_ORDER_ITEMS',
                'ORDER_ID',
                'ORPHAN_RECORD',
                order_item_id,
                'Order ID ' || order_id || ' does not exist',
                SYSDATE
            FROM stg_order_items oi
            WHERE batch_id = p_batch_id
            AND NOT EXISTS (
                SELECT 1 FROM orders o
                WHERE o.order_id = oi.order_id
            );
            
            v_orphan_count := SQL%ROWCOUNT;
            
            -- Check product references
            INSERT INTO dq_validation_errors (
                batch_id, table_name, column_name, error_type,
                record_id, error_message, created_date
            )
            SELECT 
                p_batch_id,
                'STG_ORDER_ITEMS',
                'PRODUCT_ID',
                'ORPHAN_RECORD',
                order_item_id,
                'Product ID ' || product_id || ' does not exist',
                SYSDATE
            FROM stg_order_items oi
            WHERE batch_id = p_batch_id
            AND NOT EXISTS (
                SELECT 1 FROM products p
                WHERE p.product_id = oi.product_id
            );
            
            v_orphan_count := v_orphan_count + SQL%ROWCOUNT;
        END IF;
        
        COMMIT;
        
        DBMS_OUTPUT.PUT_LINE('Orphan records found: ' || v_orphan_count);
        
        IF v_orphan_count > 0 THEN
            RAISE_APPLICATION_ERROR(-20002, 
                'Referential integrity check failed. Found ' || v_orphan_count || ' orphan records');
        END IF;
        
    END check_referential_integrity;
    
    -- =====================================================
    -- Function: get_data_quality_score
    -- Purpose: Calculate overall data quality score
    -- =====================================================
    FUNCTION get_data_quality_score(
        p_table_name    IN VARCHAR2,
        p_batch_id      IN NUMBER
    ) RETURN NUMBER AS
        v_total_records     NUMBER;
        v_error_records     NUMBER;
        v_quality_score     NUMBER;
    BEGIN
        -- Get total records
        EXECUTE IMMEDIATE 
            'SELECT COUNT(*) FROM ' || p_table_name || 
            ' WHERE batch_id = :1'
        INTO v_total_records
        USING p_batch_id;
        
        -- Get error count
        SELECT COUNT(DISTINCT record_id)
        INTO v_error_records
        FROM dq_validation_errors
        WHERE table_name = p_table_name
        AND batch_id = p_batch_id;
        
        -- Calculate quality score (0-100)
        v_quality_score := ((v_total_records - v_error_records) / 
                           NULLIF(v_total_records, 0)) * 100;
        
        RETURN ROUND(v_quality_score, 2);
        
    EXCEPTION
        WHEN OTHERS THEN
            RETURN 0;
    END get_data_quality_score;
    
    -- =====================================================
    -- Procedure: standardize_phone_numbers
    -- Purpose: Standardize phone number formats
    -- =====================================================
    PROCEDURE standardize_phone_numbers(
        p_batch_id      IN NUMBER
    ) AS
    BEGIN
        UPDATE stg_customers
        SET phone = REGEXP_REPLACE(
            REGEXP_REPLACE(phone, '[^0-9]', ''),
            '^1?([0-9]{3})([0-9]{3})([0-9]{4})$',
            '+1-\1-\2-\3'
        )
        WHERE batch_id = p_batch_id
        AND phone IS NOT NULL
        AND REGEXP_LIKE(REGEXP_REPLACE(phone, '[^0-9]', ''), '^1?[0-9]{10}$');
        
        COMMIT;
        
        DBMS_OUTPUT.PUT_LINE('Phone numbers standardized: ' || SQL%ROWCOUNT);
    END standardize_phone_numbers;
    
END PKG_DATA_QUALITY;
/
