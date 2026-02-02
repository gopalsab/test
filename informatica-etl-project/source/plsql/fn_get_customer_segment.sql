-- =====================================================
-- Function: fn_get_customer_segment
-- Purpose: Determine customer segment based on behavior
-- =====================================================

CREATE OR REPLACE FUNCTION fn_get_customer_segment(
    p_customer_id       IN NUMBER,
    p_total_revenue     IN NUMBER,
    p_order_count       IN NUMBER,
    p_last_order_days   IN NUMBER
) RETURN VARCHAR2 AS
    v_segment VARCHAR2(20);
    
    -- Constants
    c_high_value_threshold  CONSTANT NUMBER := 10000;
    c_medium_value_threshold CONSTANT NUMBER := 5000;
    c_active_days_threshold CONSTANT NUMBER := 90;
    
BEGIN
    -- Segmentation logic based on RFM (Recency, Frequency, Monetary)
    
    -- PLATINUM: High value, recently active
    IF p_total_revenue >= c_high_value_threshold AND 
       p_last_order_days <= c_active_days_threshold THEN
        v_segment := 'PLATINUM';
        
    -- GOLD: Medium-high value, recently active
    ELSIF p_total_revenue >= c_medium_value_threshold AND 
          p_last_order_days <= c_active_days_threshold THEN
        v_segment := 'GOLD';
        
    -- SILVER: Frequent buyers, recently active
    ELSIF p_order_count >= 5 AND 
          p_last_order_days <= c_active_days_threshold THEN
        v_segment := 'SILVER';
        
    -- DORMANT: No activity for 6+ months
    ELSIF p_last_order_days > 180 THEN
        v_segment := 'DORMANT';
        
    -- AT_RISK: Inactive for 3+ months
    ELSIF p_last_order_days > c_active_days_threshold THEN
        v_segment := 'AT_RISK';
        
    -- BRONZE: Active but low value
    ELSE
        v_segment := 'BRONZE';
    END IF;
    
    RETURN v_segment;
    
EXCEPTION
    WHEN OTHERS THEN
        -- Return default segment on error
        RETURN 'UNKNOWN';
END fn_get_customer_segment;
/
