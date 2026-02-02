-- =====================================================
-- Stored Procedure: sp_aggregate_product_sales
-- Purpose: Aggregate product sales by time period
-- =====================================================

CREATE OR REPLACE PROCEDURE sp_aggregate_product_sales(
    p_period_type   IN VARCHAR2, -- 'DAILY', 'WEEKLY', 'MONTHLY'
    p_start_date    IN DATE,
    p_end_date      IN DATE,
    p_status        OUT VARCHAR2,
    p_rows_inserted OUT NUMBER
) AS
    v_rows_inserted     NUMBER := 0;
    v_rows_deleted      NUMBER := 0;
    v_start_time        TIMESTAMP := SYSTIMESTAMP;
    
BEGIN
    DBMS_OUTPUT.PUT_LINE('==============================================');
    DBMS_OUTPUT.PUT_LINE('Starting Product Sales Aggregation');
    DBMS_OUTPUT.PUT_LINE('==============================================');
    DBMS_OUTPUT.PUT_LINE('Period Type: ' || p_period_type);
    DBMS_OUTPUT.PUT_LINE('Date Range: ' || TO_CHAR(p_start_date, 'YYYY-MM-DD') || 
                       ' to ' || TO_CHAR(p_end_date, 'YYYY-MM-DD'));
    
    -- Validate period type
    IF p_period_type NOT IN ('DAILY', 'WEEKLY', 'MONTHLY') THEN
        RAISE_APPLICATION_ERROR(-20001, 
            'Invalid period type. Must be DAILY, WEEKLY, or MONTHLY');
    END IF;
    
    -- Delete existing aggregates for the period
    DELETE FROM fact_product_sales
    WHERE period_type = p_period_type
    AND period_date BETWEEN p_start_date AND p_end_date;
    
    v_rows_deleted := SQL%ROWCOUNT;
    DBMS_OUTPUT.PUT_LINE('Deleted existing records: ' || v_rows_deleted);
    
    -- Insert aggregated data based on period type
    IF p_period_type = 'DAILY' THEN
        INSERT INTO fact_product_sales (
            period_type,
            period_date,
            product_id,
            category_id,
            total_quantity,
            total_revenue,
            total_cost,
            total_profit,
            avg_unit_price,
            unique_customers,
            order_count,
            created_date
        )
        SELECT 
            'DAILY' as period_type,
            TRUNC(o.order_date) as period_date,
            oi.product_id,
            p.category_id,
            SUM(oi.quantity) as total_quantity,
            SUM(oi.line_amount) as total_revenue,
            SUM(oi.quantity * p.unit_cost) as total_cost,
            SUM(oi.line_amount - (oi.quantity * p.unit_cost)) as total_profit,
            AVG(oi.unit_price) as avg_unit_price,
            COUNT(DISTINCT o.customer_id) as unique_customers,
            COUNT(DISTINCT o.order_id) as order_count,
            SYSDATE as created_date
        FROM orders o
        JOIN order_items oi ON o.order_id = oi.order_id
        JOIN products p ON oi.product_id = p.product_id
        WHERE o.order_date BETWEEN p_start_date AND p_end_date
        AND o.status = 'COMPLETED'
        GROUP BY 
            TRUNC(o.order_date),
            oi.product_id,
            p.category_id;
            
    ELSIF p_period_type = 'WEEKLY' THEN
        INSERT INTO fact_product_sales (
            period_type,
            period_date,
            product_id,
            category_id,
            total_quantity,
            total_revenue,
            total_cost,
            total_profit,
            avg_unit_price,
            unique_customers,
            order_count,
            created_date
        )
        SELECT 
            'WEEKLY' as period_type,
            TRUNC(o.order_date, 'IW') as period_date, -- ISO Week
            oi.product_id,
            p.category_id,
            SUM(oi.quantity) as total_quantity,
            SUM(oi.line_amount) as total_revenue,
            SUM(oi.quantity * p.unit_cost) as total_cost,
            SUM(oi.line_amount - (oi.quantity * p.unit_cost)) as total_profit,
            AVG(oi.unit_price) as avg_unit_price,
            COUNT(DISTINCT o.customer_id) as unique_customers,
            COUNT(DISTINCT o.order_id) as order_count,
            SYSDATE as created_date
        FROM orders o
        JOIN order_items oi ON o.order_id = oi.order_id
        JOIN products p ON oi.product_id = p.product_id
        WHERE o.order_date BETWEEN p_start_date AND p_end_date
        AND o.status = 'COMPLETED'
        GROUP BY 
            TRUNC(o.order_date, 'IW'),
            oi.product_id,
            p.category_id;
            
    ELSIF p_period_type = 'MONTHLY' THEN
        INSERT INTO fact_product_sales (
            period_type,
            period_date,
            product_id,
            category_id,
            total_quantity,
            total_revenue,
            total_cost,
            total_profit,
            avg_unit_price,
            unique_customers,
            order_count,
            created_date
        )
        SELECT 
            'MONTHLY' as period_type,
            TRUNC(o.order_date, 'MM') as period_date, -- First day of month
            oi.product_id,
            p.category_id,
            SUM(oi.quantity) as total_quantity,
            SUM(oi.line_amount) as total_revenue,
            SUM(oi.quantity * p.unit_cost) as total_cost,
            SUM(oi.line_amount - (oi.quantity * p.unit_cost)) as total_profit,
            AVG(oi.unit_price) as avg_unit_price,
            COUNT(DISTINCT o.customer_id) as unique_customers,
            COUNT(DISTINCT o.order_id) as order_count,
            SYSDATE as created_date
        FROM orders o
        JOIN order_items oi ON o.order_id = oi.order_id
        JOIN products p ON oi.product_id = p.product_id
        WHERE o.order_date BETWEEN p_start_date AND p_end_date
        AND o.status = 'COMPLETED'
        GROUP BY 
            TRUNC(o.order_date, 'MM'),
            oi.product_id,
            p.category_id;
    END IF;
    
    v_rows_inserted := SQL%ROWCOUNT;
    COMMIT;
    
    -- Set output parameters
    p_rows_inserted := v_rows_inserted;
    p_status := 'SUCCESS';
    
    DBMS_OUTPUT.PUT_LINE('==============================================');
    DBMS_OUTPUT.PUT_LINE('Product Sales Aggregation Complete');
    DBMS_OUTPUT.PUT_LINE('==============================================');
    DBMS_OUTPUT.PUT_LINE('Rows Inserted: ' || v_rows_inserted);
    DBMS_OUTPUT.PUT_LINE('Duration: ' || 
        ROUND(EXTRACT(SECOND FROM (SYSTIMESTAMP - v_start_time)), 2) || ' seconds');
    
EXCEPTION
    WHEN OTHERS THEN
        ROLLBACK;
        p_status := 'FAILED';
        p_rows_inserted := 0;
        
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
            'sp_aggregate_product_sales',
            SUBSTR(SQLERRM, 1, 4000),
            SUBSTR(DBMS_UTILITY.FORMAT_ERROR_BACKTRACE, 1, 4000),
            SYSDATE
        );
        COMMIT;
        
        RAISE;
END sp_aggregate_product_sales;
/
