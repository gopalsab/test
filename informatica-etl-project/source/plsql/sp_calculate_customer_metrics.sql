-- =====================================================
-- Stored Procedure: sp_calculate_customer_metrics
-- Purpose: Calculate comprehensive customer metrics
-- =====================================================

CREATE OR REPLACE PROCEDURE sp_calculate_customer_metrics(
    p_start_date    IN DATE,
    p_end_date      IN DATE,
    p_batch_size    IN NUMBER DEFAULT 1000,
    p_commit_freq   IN NUMBER DEFAULT 5000,
    p_status        OUT VARCHAR2,
    p_records_processed OUT NUMBER,
    p_error_count   OUT NUMBER
) AS
    -- Local variables
    v_processed_count   NUMBER := 0;
    v_error_count       NUMBER := 0;
    v_start_time        TIMESTAMP := SYSTIMESTAMP;
    v_customer_id       NUMBER;
    v_total_revenue     NUMBER(15,2);
    v_avg_order_value   NUMBER(15,2);
    v_order_count       NUMBER;
    v_last_order_date   DATE;
    v_lifetime_days     NUMBER;
    v_risk_score        NUMBER(5,2);
    v_segment_code      VARCHAR2(20);
    v_return_rate       NUMBER;
    
    -- Constants
    c_high_value_threshold  CONSTANT NUMBER := 10000;
    c_medium_value_threshold CONSTANT NUMBER := 5000;
    c_active_days_threshold CONSTANT NUMBER := 90;
    
    -- Cursor for customers
    CURSOR c_customers IS
        SELECT DISTINCT c.customer_id,
               c.registration_date,
               c.payment_history
        FROM customers c
        WHERE c.status = 'ACTIVE'
        AND EXISTS (
            SELECT 1 FROM orders o
            WHERE o.customer_id = c.customer_id
            AND o.order_date BETWEEN p_start_date AND p_end_date
        );
    
    -- Customer record type
    TYPE t_customer_ids IS TABLE OF NUMBER INDEX BY PLS_INTEGER;
    TYPE t_reg_dates IS TABLE OF DATE INDEX BY PLS_INTEGER;
    TYPE t_pay_history IS TABLE OF VARCHAR2(50) INDEX BY PLS_INTEGER;
    
    v_customer_ids      t_customer_ids;
    v_reg_dates         t_reg_dates;
    v_pay_histories     t_pay_history;
    
BEGIN
    DBMS_OUTPUT.PUT_LINE('==============================================');
    DBMS_OUTPUT.PUT_LINE('Starting Customer Metrics Calculation');
    DBMS_OUTPUT.PUT_LINE('==============================================');
    DBMS_OUTPUT.PUT_LINE('Period: ' || TO_CHAR(p_start_date, 'YYYY-MM-DD') || 
                       ' to ' || TO_CHAR(p_end_date, 'YYYY-MM-DD'));
    DBMS_OUTPUT.PUT_LINE('Batch Size: ' || p_batch_size);
    DBMS_OUTPUT.PUT_LINE('Commit Frequency: ' || p_commit_freq);
    
    -- Clear staging table for the period
    DELETE FROM stg_customer_metrics 
    WHERE metric_date BETWEEN p_start_date AND p_end_date;
    
    DBMS_OUTPUT.PUT_LINE('Cleared existing metrics: ' || SQL%ROWCOUNT || ' records');
    COMMIT;
    
    -- Process customers in batches
    OPEN c_customers;
    LOOP
        FETCH c_customers BULK COLLECT INTO 
            v_customer_ids, v_reg_dates, v_pay_histories 
        LIMIT p_batch_size;
        
        EXIT WHEN v_customer_ids.COUNT = 0;
        
        FOR i IN 1..v_customer_ids.COUNT LOOP
            BEGIN
                v_customer_id := v_customer_ids(i);
                
                -- Calculate order metrics
                SELECT 
                    NVL(SUM(o.order_amount), 0),
                    NVL(AVG(o.order_amount), 0),
                    COUNT(o.order_id),
                    MAX(o.order_date)
                INTO 
                    v_total_revenue,
                    v_avg_order_value,
                    v_order_count,
                    v_last_order_date
                FROM orders o
                WHERE o.customer_id = v_customer_id
                AND o.order_date BETWEEN p_start_date AND p_end_date;
                
                -- Calculate customer lifetime
                v_lifetime_days := TRUNC(SYSDATE - v_reg_dates(i));
                
                -- Calculate return rate
                BEGIN
                    SELECT 
                        COUNT(CASE WHEN return_flag = 'Y' THEN 1 END) / 
                        NULLIF(COUNT(*), 0)
                    INTO v_return_rate
                    FROM orders
                    WHERE customer_id = v_customer_id;
                EXCEPTION
                    WHEN NO_DATA_FOUND THEN
                        v_return_rate := 0;
                END;
                
                -- Calculate risk score
                v_risk_score := fn_calculate_risk_score(
                    v_customer_id,
                    v_pay_histories(i),
                    v_return_rate
                );
                
                -- Determine customer segment
                v_segment_code := fn_get_customer_segment(
                    v_customer_id,
                    v_total_revenue,
                    v_order_count,
                    TRUNC(SYSDATE - NVL(v_last_order_date, SYSDATE))
                );
                
                -- Insert calculated metrics
                INSERT INTO stg_customer_metrics (
                    customer_id,
                    metric_date,
                    total_revenue,
                    avg_order_value,
                    order_count,
                    last_order_date,
                    customer_lifetime_days,
                    risk_score,
                    segment_code,
                    created_date
                ) VALUES (
                    v_customer_id,
                    p_end_date,
                    v_total_revenue,
                    v_avg_order_value,
                    v_order_count,
                    v_last_order_date,
                    v_lifetime_days,
                    v_risk_score,
                    v_segment_code,
                    SYSDATE
                );
                
                v_processed_count := v_processed_count + 1;
                
                -- Commit at specified frequency
                IF MOD(v_processed_count, p_commit_freq) = 0 THEN
                    COMMIT;
                    DBMS_OUTPUT.PUT_LINE('Progress: ' || v_processed_count || ' customers processed');
                END IF;
                
            EXCEPTION
                WHEN OTHERS THEN
                    v_error_count := v_error_count + 1;
                    
                    -- Log error
                    INSERT INTO etl_error_log (
                        error_id,
                        error_date,
                        process_name,
                        error_message,
                        error_stack,
                        customer_id,
                        created_date
                    ) VALUES (
                        seq_etl_error.NEXTVAL,
                        SYSDATE,
                        'sp_calculate_customer_metrics',
                        SUBSTR(SQLERRM, 1, 4000),
                        SUBSTR(DBMS_UTILITY.FORMAT_ERROR_BACKTRACE, 1, 4000),
                        v_customer_id,
                        SYSDATE
                    );
                    
                    -- Continue processing
                    CONTINUE;
            END;
        END LOOP;
    END LOOP;
    
    CLOSE c_customers;
    COMMIT;
    
    -- Set output parameters
    p_records_processed := v_processed_count;
    p_error_count := v_error_count;
    p_status := 'SUCCESS';
    
    DBMS_OUTPUT.PUT_LINE('==============================================');
    DBMS_OUTPUT.PUT_LINE('Customer Metrics Calculation Complete');
    DBMS_OUTPUT.PUT_LINE('==============================================');
    DBMS_OUTPUT.PUT_LINE('Total Processed: ' || v_processed_count);
    DBMS_OUTPUT.PUT_LINE('Total Errors: ' || v_error_count);
    DBMS_OUTPUT.PUT_LINE('Success Rate: ' || 
        ROUND((v_processed_count - v_error_count) / NULLIF(v_processed_count, 0) * 100, 2) || '%');
    DBMS_OUTPUT.PUT_LINE('Duration: ' || 
        ROUND(EXTRACT(SECOND FROM (SYSTIMESTAMP - v_start_time)), 2) || ' seconds');
    
EXCEPTION
    WHEN OTHERS THEN
        ROLLBACK;
        p_status := 'FAILED';
        p_records_processed := v_processed_count;
        p_error_count := v_error_count;
        
        DBMS_OUTPUT.PUT_LINE('ERROR: ' || SQLERRM);
        DBMS_OUTPUT.PUT_LINE('STACK: ' || DBMS_UTILITY.FORMAT_ERROR_BACKTRACE);
        
        -- Log critical error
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
            'sp_calculate_customer_metrics',
            SUBSTR(SQLERRM, 1, 4000),
            SUBSTR(DBMS_UTILITY.FORMAT_ERROR_BACKTRACE, 1, 4000),
            SYSDATE
        );
        COMMIT;
        
        RAISE;
END sp_calculate_customer_metrics;
/
