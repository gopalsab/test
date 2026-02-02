-- =====================================================
-- Package: PKG_CUSTOMER_ANALYTICS
-- Purpose: Complex customer analytics and aggregations
-- =====================================================

CREATE OR REPLACE PACKAGE PKG_CUSTOMER_ANALYTICS AS
    
    -- Type definitions
    TYPE t_customer_metrics IS RECORD (
        customer_id         NUMBER,
        total_revenue       NUMBER(15,2),
        avg_order_value     NUMBER(15,2),
        order_count         NUMBER,
        last_order_date     DATE,
        customer_lifetime   NUMBER,
        risk_score          NUMBER(5,2),
        segment_code        VARCHAR2(20)
    );
    
    TYPE t_customer_metrics_tab IS TABLE OF t_customer_metrics;
    
    -- Public procedures and functions
    PROCEDURE calculate_customer_metrics(
        p_start_date    IN DATE,
        p_end_date      IN DATE,
        p_batch_size    IN NUMBER DEFAULT 1000,
        p_commit_freq   IN NUMBER DEFAULT 5000
    );
    
    FUNCTION get_customer_segment(
        p_customer_id       IN NUMBER,
        p_total_revenue     IN NUMBER,
        p_order_count       IN NUMBER,
        p_last_order_days   IN NUMBER
    ) RETURN VARCHAR2;
    
    FUNCTION calculate_risk_score(
        p_customer_id       IN NUMBER,
        p_payment_history   IN VARCHAR2,
        p_return_rate       IN NUMBER
    ) RETURN NUMBER;
    
    PROCEDURE aggregate_product_sales(
        p_period_type   IN VARCHAR2, -- 'DAILY', 'WEEKLY', 'MONTHLY'
        p_start_date    IN DATE,
        p_end_date      IN DATE
    );
    
END PKG_CUSTOMER_ANALYTICS;
/

CREATE OR REPLACE PACKAGE BODY PKG_CUSTOMER_ANALYTICS AS

    -- Private constants
    c_high_value_threshold  CONSTANT NUMBER := 10000;
    c_medium_value_threshold CONSTANT NUMBER := 5000;
    c_active_days_threshold CONSTANT NUMBER := 90;
    
    -- =====================================================
    -- Procedure: calculate_customer_metrics
    -- Purpose: Calculate comprehensive customer metrics
    -- =====================================================
    PROCEDURE calculate_customer_metrics(
        p_start_date    IN DATE,
        p_end_date      IN DATE,
        p_batch_size    IN NUMBER DEFAULT 1000,
        p_commit_freq   IN NUMBER DEFAULT 5000
    ) AS
        v_processed_count   NUMBER := 0;
        v_error_count       NUMBER := 0;
        v_start_time        TIMESTAMP := SYSTIMESTAMP;
        
        CURSOR c_customers IS
            SELECT DISTINCT c.customer_id
            FROM customers c
            WHERE c.status = 'ACTIVE'
            AND EXISTS (
                SELECT 1 FROM orders o
                WHERE o.customer_id = c.customer_id
                AND o.order_date BETWEEN p_start_date AND p_end_date
            );
        
        TYPE t_customer_ids IS TABLE OF NUMBER INDEX BY PLS_INTEGER;
        v_customer_ids t_customer_ids;
        
    BEGIN
        DBMS_OUTPUT.PUT_LINE('Starting customer metrics calculation...');
        DBMS_OUTPUT.PUT_LINE('Period: ' || TO_CHAR(p_start_date, 'YYYY-MM-DD') || 
                           ' to ' || TO_CHAR(p_end_date, 'YYYY-MM-DD'));
        
        -- Clear staging table
        DELETE FROM stg_customer_metrics 
        WHERE metric_date BETWEEN p_start_date AND p_end_date;
        
        OPEN c_customers;
        LOOP
            FETCH c_customers BULK COLLECT INTO v_customer_ids LIMIT p_batch_size;
            EXIT WHEN v_customer_ids.COUNT = 0;
            
            FOR i IN 1..v_customer_ids.COUNT LOOP
                BEGIN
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
                    )
                    SELECT 
                        v_customer_ids(i),
                        p_end_date,
                        NVL(SUM(o.order_amount), 0),
                        NVL(AVG(o.order_amount), 0),
                        COUNT(o.order_id),
                        MAX(o.order_date),
                        TRUNC(SYSDATE - c.registration_date),
                        calculate_risk_score(
                            v_customer_ids(i),
                            c.payment_history,
                            NVL(r.return_rate, 0)
                        ),
                        get_customer_segment(
                            v_customer_ids(i),
                            NVL(SUM(o.order_amount), 0),
                            COUNT(o.order_id),
                            TRUNC(SYSDATE - MAX(o.order_date))
                        ),
                        SYSDATE
                    FROM customers c
                    LEFT JOIN orders o ON c.customer_id = o.customer_id
                        AND o.order_date BETWEEN p_start_date AND p_end_date
                    LEFT JOIN (
                        SELECT customer_id, 
                               COUNT(CASE WHEN return_flag = 'Y' THEN 1 END) / 
                               NULLIF(COUNT(*), 0) as return_rate
                        FROM orders
                        GROUP BY customer_id
                    ) r ON c.customer_id = r.customer_id
                    WHERE c.customer_id = v_customer_ids(i)
                    GROUP BY c.customer_id, c.registration_date, 
                             c.payment_history, r.return_rate;
                    
                    v_processed_count := v_processed_count + 1;
                    
                    -- Commit at specified frequency
                    IF MOD(v_processed_count, p_commit_freq) = 0 THEN
                        COMMIT;
                        DBMS_OUTPUT.PUT_LINE('Processed: ' || v_processed_count || ' customers');
                    END IF;
                    
                EXCEPTION
                    WHEN OTHERS THEN
                        v_error_count := v_error_count + 1;
                        INSERT INTO etl_error_log (
                            error_date, process_name, error_message, 
                            customer_id, created_date
                        ) VALUES (
                            SYSDATE, 'calculate_customer_metrics', SQLERRM,
                            v_customer_ids(i), SYSDATE
                        );
                END;
            END LOOP;
        END LOOP;
        
        CLOSE c_customers;
        COMMIT;
        
        DBMS_OUTPUT.PUT_LINE('Completed: ' || v_processed_count || ' customers processed');
        DBMS_OUTPUT.PUT_LINE('Errors: ' || v_error_count);
        DBMS_OUTPUT.PUT_LINE('Duration: ' || 
            TO_CHAR(EXTRACT(SECOND FROM (SYSTIMESTAMP - v_start_time))) || ' seconds');
        
    END calculate_customer_metrics;
    
    -- =====================================================
    -- Function: get_customer_segment
    -- Purpose: Determine customer segment based on behavior
    -- =====================================================
    FUNCTION get_customer_segment(
        p_customer_id       IN NUMBER,
        p_total_revenue     IN NUMBER,
        p_order_count       IN NUMBER,
        p_last_order_days   IN NUMBER
    ) RETURN VARCHAR2 AS
        v_segment VARCHAR2(20);
    BEGIN
        -- Segmentation logic
        IF p_total_revenue >= c_high_value_threshold AND 
           p_last_order_days <= c_active_days_threshold THEN
            v_segment := 'PLATINUM';
        ELSIF p_total_revenue >= c_medium_value_threshold AND 
              p_last_order_days <= c_active_days_threshold THEN
            v_segment := 'GOLD';
        ELSIF p_order_count >= 5 AND 
              p_last_order_days <= c_active_days_threshold THEN
            v_segment := 'SILVER';
        ELSIF p_last_order_days > 180 THEN
            v_segment := 'DORMANT';
        ELSIF p_last_order_days > c_active_days_threshold THEN
            v_segment := 'AT_RISK';
        ELSE
            v_segment := 'BRONZE';
        END IF;
        
        RETURN v_segment;
    END get_customer_segment;
    
    -- =====================================================
    -- Function: calculate_risk_score
    -- Purpose: Calculate customer credit risk score
    -- =====================================================
    FUNCTION calculate_risk_score(
        p_customer_id       IN NUMBER,
        p_payment_history   IN VARCHAR2,
        p_return_rate       IN NUMBER
    ) RETURN NUMBER AS
        v_risk_score        NUMBER(5,2) := 0;
        v_late_payments     NUMBER;
        v_avg_payment_days  NUMBER;
    BEGIN
        -- Calculate late payment count
        SELECT COUNT(*), AVG(payment_delay_days)
        INTO v_late_payments, v_avg_payment_days
        FROM payment_history
        WHERE customer_id = p_customer_id
        AND payment_delay_days > 0;
        
        -- Risk scoring algorithm
        v_risk_score := 100; -- Start with perfect score
        
        -- Deduct for late payments
        v_risk_score := v_risk_score - (v_late_payments * 5);
        
        -- Deduct for average payment delay
        v_risk_score := v_risk_score - (v_avg_payment_days * 2);
        
        -- Deduct for high return rate
        v_risk_score := v_risk_score - (p_return_rate * 20);
        
        -- Ensure score is between 0 and 100
        v_risk_score := GREATEST(0, LEAST(100, v_risk_score));
        
        RETURN v_risk_score;
        
    EXCEPTION
        WHEN NO_DATA_FOUND THEN
            RETURN 100; -- No payment history = perfect score
        WHEN OTHERS THEN
            RETURN 50; -- Default medium risk
    END calculate_risk_score;
    
    -- =====================================================
    -- Procedure: aggregate_product_sales
    -- Purpose: Aggregate product sales by time period
    -- =====================================================
    PROCEDURE aggregate_product_sales(
        p_period_type   IN VARCHAR2,
        p_start_date    IN DATE,
        p_end_date      IN DATE
    ) AS
        v_period_key    VARCHAR2(20);
    BEGIN
        DBMS_OUTPUT.PUT_LINE('Aggregating product sales: ' || p_period_type);
        
        -- Delete existing aggregates for the period
        DELETE FROM fact_product_sales
        WHERE period_type = p_period_type
        AND period_date BETWEEN p_start_date AND p_end_date;
        
        -- Insert aggregated data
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
            p_period_type,
            CASE p_period_type
                WHEN 'DAILY' THEN TRUNC(o.order_date)
                WHEN 'WEEKLY' THEN TRUNC(o.order_date, 'IW')
                WHEN 'MONTHLY' THEN TRUNC(o.order_date, 'MM')
            END as period_date,
            oi.product_id,
            p.category_id,
            SUM(oi.quantity) as total_quantity,
            SUM(oi.line_amount) as total_revenue,
            SUM(oi.quantity * p.unit_cost) as total_cost,
            SUM(oi.line_amount - (oi.quantity * p.unit_cost)) as total_profit,
            AVG(oi.unit_price) as avg_unit_price,
            COUNT(DISTINCT o.customer_id) as unique_customers,
            COUNT(DISTINCT o.order_id) as order_count,
            SYSDATE
        FROM orders o
        JOIN order_items oi ON o.order_id = oi.order_id
        JOIN products p ON oi.product_id = p.product_id
        WHERE o.order_date BETWEEN p_start_date AND p_end_date
        AND o.status = 'COMPLETED'
        GROUP BY 
            CASE p_period_type
                WHEN 'DAILY' THEN TRUNC(o.order_date)
                WHEN 'WEEKLY' THEN TRUNC(o.order_date, 'IW')
                WHEN 'MONTHLY' THEN TRUNC(o.order_date, 'MM')
            END,
            oi.product_id,
            p.category_id;
        
        COMMIT;
        
        DBMS_OUTPUT.PUT_LINE('Rows inserted: ' || SQL%ROWCOUNT);
        
    END aggregate_product_sales;
    
END PKG_CUSTOMER_ANALYTICS;
/
