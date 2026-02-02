-- =====================================================
-- Stored Procedure: sp_check_referential_integrity
-- Purpose: Validate foreign key relationships
-- =====================================================

CREATE OR REPLACE PROCEDURE sp_check_referential_integrity(
    p_table_name    IN VARCHAR2,
    p_batch_id      IN NUMBER,
    p_status        OUT VARCHAR2,
    p_orphan_count  OUT NUMBER
) AS
    v_orphan_count  NUMBER := 0;
    v_temp_count    NUMBER;
    
BEGIN
    DBMS_OUTPUT.PUT_LINE('==============================================');
    DBMS_OUTPUT.PUT_LINE('Checking Referential Integrity');
    DBMS_OUTPUT.PUT_LINE('==============================================');
    DBMS_OUTPUT.PUT_LINE('Table: ' || p_table_name);
    DBMS_OUTPUT.PUT_LINE('Batch ID: ' || p_batch_id);
    
    -- Validate table name
    IF p_table_name NOT IN ('STG_ORDERS', 'STG_ORDER_ITEMS') THEN
        RAISE_APPLICATION_ERROR(-20001, 
            'Invalid table name. Must be STG_ORDERS or STG_ORDER_ITEMS');
    END IF;
    
    -- Check STG_ORDERS
    IF p_table_name = 'STG_ORDERS' THEN
        
        -- Check customer references
        DBMS_OUTPUT.PUT_LINE('Checking customer references...');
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
            'STG_ORDERS',
            'CUSTOMER_ID',
            'ORPHAN_RECORD',
            o.order_id,
            'Customer ID ' || o.customer_id || ' does not exist in CUSTOMERS table',
            SYSDATE
        FROM stg_orders o
        WHERE o.batch_id = p_batch_id
        AND NOT EXISTS (
            SELECT 1 FROM customers c
            WHERE c.customer_id = o.customer_id
        );
        
        v_temp_count := SQL%ROWCOUNT;
        v_orphan_count := v_orphan_count + v_temp_count;
        DBMS_OUTPUT.PUT_LINE('  - Orphan customer references: ' || v_temp_count);
        
    -- Check STG_ORDER_ITEMS
    ELSIF p_table_name = 'STG_ORDER_ITEMS' THEN
        
        -- Check order references
        DBMS_OUTPUT.PUT_LINE('Checking order references...');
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
            'STG_ORDER_ITEMS',
            'ORDER_ID',
            'ORPHAN_RECORD',
            oi.order_item_id,
            'Order ID ' || oi.order_id || ' does not exist in ORDERS table',
            SYSDATE
        FROM stg_order_items oi
        WHERE oi.batch_id = p_batch_id
        AND NOT EXISTS (
            SELECT 1 FROM orders o
            WHERE o.order_id = oi.order_id
        );
        
        v_temp_count := SQL%ROWCOUNT;
        v_orphan_count := v_orphan_count + v_temp_count;
        DBMS_OUTPUT.PUT_LINE('  - Orphan order references: ' || v_temp_count);
        
        -- Check product references
        DBMS_OUTPUT.PUT_LINE('Checking product references...');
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
            'STG_ORDER_ITEMS',
            'PRODUCT_ID',
            'ORPHAN_RECORD',
            oi.order_item_id,
            'Product ID ' || oi.product_id || ' does not exist in PRODUCTS table',
            SYSDATE
        FROM stg_order_items oi
        WHERE oi.batch_id = p_batch_id
        AND NOT EXISTS (
            SELECT 1 FROM products p
            WHERE p.product_id = oi.product_id
        );
        
        v_temp_count := SQL%ROWCOUNT;
        v_orphan_count := v_orphan_count + v_temp_count;
        DBMS_OUTPUT.PUT_LINE('  - Orphan product references: ' || v_temp_count);
        
    END IF;
    
    COMMIT;
    
    -- Set output parameters
    p_orphan_count := v_orphan_count;
    
    DBMS_OUTPUT.PUT_LINE('==============================================');
    DBMS_OUTPUT.PUT_LINE('Referential Integrity Check Complete');
    DBMS_OUTPUT.PUT_LINE('==============================================');
    DBMS_OUTPUT.PUT_LINE('Total Orphan Records: ' || v_orphan_count);
    
    -- Determine status
    IF v_orphan_count > 0 THEN
        p_status := 'FAILED';
        DBMS_OUTPUT.PUT_LINE('Status: FAILED - Orphan records found');
        RAISE_APPLICATION_ERROR(-20002, 
            'Referential integrity check failed. Found ' || v_orphan_count || 
            ' orphan records in ' || p_table_name);
    ELSE
        p_status := 'SUCCESS';
        DBMS_OUTPUT.PUT_LINE('Status: SUCCESS - No orphan records');
    END IF;
    
EXCEPTION
    WHEN OTHERS THEN
        ROLLBACK;
        p_status := 'ERROR';
        p_orphan_count := v_orphan_count;
        
        DBMS_OUTPUT.PUT_LINE('ERROR: ' || SQLERRM);
        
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
            'sp_check_referential_integrity',
            SUBSTR(SQLERRM, 1, 4000),
            SUBSTR(DBMS_UTILITY.FORMAT_ERROR_BACKTRACE, 1, 4000),
            SYSDATE
        );
        COMMIT;
        
        RAISE;
END sp_check_referential_integrity;
/
