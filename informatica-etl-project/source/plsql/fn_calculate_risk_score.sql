-- =====================================================
-- Function: fn_calculate_risk_score
-- Purpose: Calculate customer credit risk score (0-100)
-- =====================================================

CREATE OR REPLACE FUNCTION fn_calculate_risk_score(
    p_customer_id       IN NUMBER,
    p_payment_history   IN VARCHAR2,
    p_return_rate       IN NUMBER
) RETURN NUMBER AS
    v_risk_score        NUMBER(5,2) := 100; -- Start with perfect score
    v_late_payments     NUMBER := 0;
    v_avg_payment_days  NUMBER := 0;
    v_total_payments    NUMBER := 0;
    
BEGIN
    -- Calculate late payment statistics
    BEGIN
        SELECT 
            COUNT(*),
            COUNT(CASE WHEN payment_delay_days > 0 THEN 1 END),
            NVL(AVG(CASE WHEN payment_delay_days > 0 THEN payment_delay_days END), 0)
        INTO 
            v_total_payments,
            v_late_payments,
            v_avg_payment_days
        FROM payment_history
        WHERE customer_id = p_customer_id;
        
    EXCEPTION
        WHEN NO_DATA_FOUND THEN
            -- No payment history = perfect score
            RETURN 100;
    END;
    
    -- Risk scoring algorithm
    -- Start with perfect score of 100 and deduct points
    
    -- Deduct for late payments (5 points per late payment)
    v_risk_score := v_risk_score - (v_late_payments * 5);
    
    -- Deduct for average payment delay (2 points per day)
    v_risk_score := v_risk_score - (v_avg_payment_days * 2);
    
    -- Deduct for high return rate (20 points per 100% return rate)
    v_risk_score := v_risk_score - (NVL(p_return_rate, 0) * 20);
    
    -- Additional deduction based on payment history flag
    IF p_payment_history = 'POOR' THEN
        v_risk_score := v_risk_score - 15;
    ELSIF p_payment_history = 'FAIR' THEN
        v_risk_score := v_risk_score - 10;
    ELSIF p_payment_history = 'GOOD' THEN
        v_risk_score := v_risk_score - 5;
    -- EXCELLENT gets no deduction
    END IF;
    
    -- Bonus for consistent payment history
    IF v_total_payments > 10 AND v_late_payments = 0 THEN
        v_risk_score := v_risk_score + 5;
    END IF;
    
    -- Ensure score is between 0 and 100
    v_risk_score := GREATEST(0, LEAST(100, v_risk_score));
    
    RETURN ROUND(v_risk_score, 2);
    
EXCEPTION
    WHEN OTHERS THEN
        -- Return medium risk score on error
        RETURN 50;
END fn_calculate_risk_score;
/
