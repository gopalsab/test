"""
PySpark Business Logic Module for COBOL ETL Migration
======================================================
This module converts procedural COBOL logic from the PROCEDURE DIVISION
into functional PySpark DataFrame transformations.

COBOL Paragraphs Implemented:
- 3200-VALIDATE-CUSTOMER: Customer existence and status validation
- 3300-VALIDATE-PRODUCT: Product existence, status, and stock validation
- 3400-VALIDATE-QUANTITY: Quantity validation
- 3500-CALCULATE-ORDER-TOTALS: Price calculations and discounts
- 3510-APPLY-PRICING-RULES: Volume-based discount application
- 3600-CHECK-CREDIT-LIMIT: Credit limit validation

Author: Migration Team
Date: 2026-01-09
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, lit, when, coalesce, greatest,
    current_date, date_format
)
from decimal import Decimal


# ==============================================================================
# REJECTION CODES AND MESSAGES (from COBOL WORKING-STORAGE)
# ==============================================================================
REJECTION_CODES = {
    'CUSTOMER_NOT_FOUND': 'CNF',
    'INACTIVE_CUSTOMER': 'IAC',
    'PRODUCT_NOT_FOUND': 'PNF',
    'PRODUCT_INACTIVE': 'PIA',
    'INSUFFICIENT_STOCK': 'IST',
    'INVALID_QUANTITY': 'IQT',
    'CREDIT_LIMIT_EXCEEDED': 'CLE'
}

REJECTION_MESSAGES = {
    'CNF': 'CUSTOMER NOT FOUND IN MASTER FILE',
    'IAC': 'CUSTOMER ACCOUNT IS INACTIVE OR SUSPENDED',
    'PNF': 'PRODUCT NOT FOUND IN CATALOG',
    'PIA': 'PRODUCT IS DISCONTINUED OR INACTIVE',
    'IST': 'INSUFFICIENT STOCK AVAILABLE',
    'IQT': 'INVALID QUANTITY - MUST BE GREATER THAN ZERO',
    'CLE': 'ORDER EXCEEDS CUSTOMER CREDIT LIMIT'
}


# ==============================================================================
# PARAGRAPH 3200-VALIDATE-CUSTOMER
# ==============================================================================
def validate_customer(orders_df: DataFrame, customers_df: DataFrame, 
                      processing_date: int) -> tuple:
    """
    Validate customer existence and active status.
    
    COBOL Logic:
        MOVE OT-CUSTOMER-ID TO CM-CUSTOMER-ID
        READ CUSTOMER-MASTER-FILE
            INVALID KEY
                ADD 1 TO WS-CUSTOMER-NOT-FOUND
                MOVE 'CNF' TO RO-REJECTION-CODE
                PERFORM 3800-WRITE-REJECTED-ORDER
            NOT INVALID KEY
                IF NOT CM-ACTIVE
                    ADD 1 TO WS-INACTIVE-CUSTOMER
                    MOVE 'IAC' TO RO-REJECTION-CODE
                    PERFORM 3800-WRITE-REJECTED-ORDER
                END-IF
        END-READ.
    
    Args:
        orders_df: DataFrame with order transactions
        customers_df: DataFrame with customer master records
        processing_date: Current processing date (YYYYMMDD format)
        
    Returns:
        Tuple of (validated_df, rejected_df)
    """
    # Perform LEFT JOIN to identify customers not found
    joined_df = orders_df.alias("o").join(
        customers_df.alias("c"),
        col("o.customer_id") == col("c.customer_id"),
        "left"
    )
    
    # Separate validated from rejected orders
    # Reject if customer not found (NULL after left join)
    rejected_customer_not_found = joined_df.filter(
        col("c.customer_id").isNull()
    ).select(
        col("o.order_id"),
        col("o.customer_id"),
        lit(REJECTION_CODES['CUSTOMER_NOT_FOUND']).alias("rejection_code"),
        lit(REJECTION_MESSAGES['CNF']).alias("rejection_reason"),
        lit(processing_date).alias("processing_date")
    )
    
    # Reject if customer is not active (status != 'A')
    rejected_inactive_customer = joined_df.filter(
        col("c.customer_id").isNotNull() & (col("c.status") != 'A')
    ).select(
        col("o.order_id"),
        col("o.customer_id"),
        lit(REJECTION_CODES['INACTIVE_CUSTOMER']).alias("rejection_code"),
        lit(REJECTION_MESSAGES['IAC']).alias("rejection_reason"),
        lit(processing_date).alias("processing_date")
    )
    
    # Orders that pass customer validation
    validated_df = joined_df.filter(
        col("c.customer_id").isNotNull() & (col("c.status") == 'A')
    ).select(
        col("o.*"),  # All order fields
        col("c.customer_name"),
        col("c.customer_type"),
        col("c.credit_limit"),
        col("c.current_balance"),
        col("c.discount_tier")
    )
    
    # Combine all customer-related rejections
    rejected_df = rejected_customer_not_found.union(rejected_inactive_customer)
    
    return (validated_df, rejected_df)


# ==============================================================================
# PARAGRAPH 3300-VALIDATE-PRODUCT
# ==============================================================================
def validate_product(orders_df: DataFrame, products_df: DataFrame,
                     processing_date: int) -> tuple:
    """
    Validate product existence, active status, and stock availability.
    
    COBOL Logic:
        MOVE OT-PRODUCT-ID TO PC-PRODUCT-ID
        READ PRODUCT-CATALOG-FILE
            INVALID KEY
                ADD 1 TO WS-PRODUCT-NOT-FOUND
                MOVE 'PNF' TO RO-REJECTION-CODE
                PERFORM 3800-WRITE-REJECTED-ORDER
            NOT INVALID KEY
                IF NOT PC-ACTIVE
                    MOVE 'PIA' TO RO-REJECTION-CODE
                    PERFORM 3800-WRITE-REJECTED-ORDER
                ELSE
                    IF OT-QUANTITY > PC-STOCK-QUANTITY
                        MOVE 'IST' TO RO-REJECTION-CODE
                        PERFORM 3800-WRITE-REJECTED-ORDER
                    END-IF
                END-IF
        END-READ.
    
    Args:
        orders_df: DataFrame with orders (already validated for customer)
        products_df: DataFrame with product catalog records
        processing_date: Current processing date (YYYYMMDD format)
        
    Returns:
        Tuple of (validated_df, rejected_df)
    """
    # Perform LEFT JOIN to identify products not found
    joined_df = orders_df.alias("o").join(
        products_df.alias("p"),
        col("o.product_id") == col("p.product_id"),
        "left"
    )
    
    # Reject if product not found (NULL after left join)
    rejected_product_not_found = joined_df.filter(
        col("p.product_id").isNull()
    ).select(
        col("o.order_id"),
        col("o.customer_id"),
        lit(REJECTION_CODES['PRODUCT_NOT_FOUND']).alias("rejection_code"),
        lit(REJECTION_MESSAGES['PNF']).alias("rejection_reason"),
        lit(processing_date).alias("processing_date")
    )
    
    # Reject if product is not active (status != 'A')
    rejected_product_inactive = joined_df.filter(
        col("p.product_id").isNotNull() & (col("p.status") != 'A')
    ).select(
        col("o.order_id"),
        col("o.customer_id"),
        lit(REJECTION_CODES['PRODUCT_INACTIVE']).alias("rejection_code"),
        lit(REJECTION_MESSAGES['PIA']).alias("rejection_reason"),
        lit(processing_date).alias("processing_date")
    )
    
    # Reject if insufficient stock (quantity > stock_quantity)
    rejected_insufficient_stock = joined_df.filter(
        col("p.product_id").isNotNull() & 
        (col("p.status") == 'A') &
        (col("o.quantity") > col("p.stock_quantity"))
    ).select(
        col("o.order_id"),
        col("o.customer_id"),
        lit(REJECTION_CODES['INSUFFICIENT_STOCK']).alias("rejection_code"),
        lit(REJECTION_MESSAGES['IST']).alias("rejection_reason"),
        lit(processing_date).alias("processing_date")
    )
    
    # Orders that pass product validation
    validated_df = joined_df.filter(
        col("p.product_id").isNotNull() & 
        (col("p.status") == 'A') &
        (col("o.quantity") <= col("p.stock_quantity"))
    ).select(
        col("o.*"),  # All order and customer fields
        col("p.product_name"),
        col("p.category_code"),
        col("p.base_price"),
        col("p.cost_price"),
        col("p.stock_quantity"),
        col("p.taxable_flag")
    )
    
    # Combine all product-related rejections
    rejected_df = rejected_product_not_found.union(
        rejected_product_inactive
    ).union(rejected_insufficient_stock)
    
    return (validated_df, rejected_df)


# ==============================================================================
# PARAGRAPH 3400-VALIDATE-QUANTITY
# ==============================================================================
def validate_quantity(orders_df: DataFrame, processing_date: int) -> tuple:
    """
    Validate that order quantity is greater than zero.
    
    COBOL Logic:
        IF OT-QUANTITY <= ZERO
            ADD 1 TO WS-INVALID-QUANTITY
            MOVE 'IQT' TO RO-REJECTION-CODE
            MOVE WS-REJECT-INVALID-QTY TO RO-REJECTION-REASON
            PERFORM 3800-WRITE-REJECTED-ORDER
        END-IF.
    
    Args:
        orders_df: DataFrame with orders (already validated for customer and product)
        processing_date: Current processing date (YYYYMMDD format)
        
    Returns:
        Tuple of (validated_df, rejected_df)
    """
    # Reject if quantity <= 0
    rejected_df = orders_df.filter(
        col("quantity") <= 0
    ).select(
        col("order_id"),
        col("customer_id"),
        lit(REJECTION_CODES['INVALID_QUANTITY']).alias("rejection_code"),
        lit(REJECTION_MESSAGES['IQT']).alias("rejection_reason"),
        lit(processing_date).alias("processing_date")
    )
    
    # Orders that pass quantity validation
    validated_df = orders_df.filter(col("quantity") > 0)
    
    return (validated_df, rejected_df)


# ==============================================================================
# PARAGRAPH 3510-APPLY-PRICING-RULES
# ==============================================================================
def apply_pricing_rules(orders_df: DataFrame, pricing_rules_df: DataFrame) -> DataFrame:
    """
    Apply volume-based discount rules based on customer type and quantity.
    
    COBOL Logic:
        MOVE OT-DISCOUNT-PCT TO WS-APPLIED-DISCOUNT
        PERFORM VARYING PR-IDX FROM 1 BY 1
            UNTIL PR-IDX > WS-PRICING-RULE-COUNT
            IF WS-PR-CUST-TYPE(PR-IDX) = CM-CUSTOMER-TYPE
                IF OT-QUANTITY >= WS-PR-MIN-QTY(PR-IDX)
                    IF OT-QUANTITY <= WS-PR-MAX-QTY(PR-IDX)
                        IF WS-PR-DISCOUNT(PR-IDX) > WS-APPLIED-DISCOUNT
                            MOVE WS-PR-DISCOUNT(PR-IDX) TO WS-APPLIED-DISCOUNT
                        END-IF
                    END-IF
                END-IF
            END-IF
        END-PERFORM.
    
    Args:
        orders_df: DataFrame with orders
        pricing_rules_df: DataFrame with pricing rules
        
    Returns:
        DataFrame with applied_discount column added
    """
    # Join orders with pricing rules on customer type
    joined_df = orders_df.alias("o").join(
        pricing_rules_df.alias("pr"),
        (col("o.customer_type") == col("pr.customer_type")) &
        (col("o.category_code") == col("pr.product_category")) &
        (col("o.quantity") >= col("pr.min_quantity")) &
        (col("o.quantity") <= col("pr.max_quantity")),
        "left"
    )
    
    # Select the maximum discount that applies (COBOL logic: if discount > current, use it)
    # Using greatest() to get the higher value between order discount and rule discount
    result_df = joined_df.withColumn(
        "applied_discount",
        when(
            col("pr.discount_pct").isNotNull(),
            greatest(col("o.discount_pct"), col("pr.discount_pct"))
        ).otherwise(col("o.discount_pct"))
    )
    
    # Drop duplicate columns from join and select only order fields
    result_df = result_df.select(
        col("o.*"),
        col("applied_discount")
    ).dropDuplicates(["order_id"])
    
    return result_df


# ==============================================================================
# PARAGRAPH 3500-CALCULATE-ORDER-TOTALS
# ==============================================================================
def calculate_order_totals(orders_df: DataFrame, pricing_rules_df: DataFrame) -> DataFrame:
    """
    Calculate order totals including subtotal, discount, tax, total, and profit.
    
    COBOL Logic:
        COMPUTE WS-SUBTOTAL = OT-QUANTITY * PC-BASE-PRICE
        PERFORM 3510-APPLY-PRICING-RULES
        COMPUTE WS-DISCOUNT-AMOUNT = WS-SUBTOTAL * WS-APPLIED-DISCOUNT / 100
        IF PC-TAXABLE-FLAG = 'Y'
            COMPUTE WS-TAX-AMOUNT = 
                (WS-SUBTOTAL - WS-DISCOUNT-AMOUNT) * OT-TAX-RATE / 100
        ELSE
            MOVE ZERO TO WS-TAX-AMOUNT
        END-IF
        COMPUTE WS-TOTAL-AMOUNT = 
            WS-SUBTOTAL - WS-DISCOUNT-AMOUNT + WS-TAX-AMOUNT
        COMPUTE WS-COST-AMOUNT = OT-QUANTITY * PC-COST-PRICE
        COMPUTE WS-PROFIT-MARGIN = WS-TOTAL-AMOUNT - WS-COST-AMOUNT.
    
    Args:
        orders_df: DataFrame with validated orders
        pricing_rules_df: DataFrame with pricing rules
        
    Returns:
        DataFrame with calculation columns added
    """
    # First apply pricing rules to get applied_discount
    orders_with_discount = apply_pricing_rules(orders_df, pricing_rules_df)
    
    # Calculate subtotal: quantity * base_price
    result_df = orders_with_discount.withColumn(
        "subtotal",
        (col("quantity") * col("base_price")).cast("decimal(11,2)")
    )
    
    # Calculate discount amount: subtotal * applied_discount / 100
    result_df = result_df.withColumn(
        "discount_amount",
        (col("subtotal") * col("applied_discount") / 100.0).cast("decimal(9,2)")
    )
    
    # Calculate tax amount: (subtotal - discount) * tax_rate / 100 if taxable
    result_df = result_df.withColumn(
        "tax_amount",
        when(
            col("taxable_flag") == 'Y',
            ((col("subtotal") - col("discount_amount")) * col("tax_rate") / 100.0)
        ).otherwise(lit(0.0)).cast("decimal(9,2)")
    )
    
    # Calculate total amount: subtotal - discount + tax
    result_df = result_df.withColumn(
        "total_amount",
        (col("subtotal") - col("discount_amount") + col("tax_amount")).cast("decimal(11,2)")
    )
    
    # Calculate cost amount: quantity * cost_price
    result_df = result_df.withColumn(
        "cost_amount",
        (col("quantity") * col("cost_price")).cast("decimal(11,2)")
    )
    
    # Calculate profit margin: total_amount - cost_amount
    result_df = result_df.withColumn(
        "profit_margin",
        (col("total_amount") - col("cost_amount")).cast("decimal(7,2)")
    )
    
    return result_df


# ==============================================================================
# PARAGRAPH 3600-CHECK-CREDIT-LIMIT
# ==============================================================================
def check_credit_limit(orders_df: DataFrame, processing_date: int) -> tuple:
    """
    Validate that order total does not exceed customer's available credit.
    
    COBOL Logic:
        COMPUTE WS-AVAILABLE-CREDIT = 
            CM-CREDIT-LIMIT - CM-CURRENT-BALANCE
        IF WS-TOTAL-AMOUNT > WS-AVAILABLE-CREDIT
            ADD 1 TO WS-CREDIT-LIMIT-EXCEED
            MOVE 'CLE' TO RO-REJECTION-CODE
            MOVE WS-REJECT-CREDIT-EXCEED TO RO-REJECTION-REASON
            PERFORM 3800-WRITE-REJECTED-ORDER
        END-IF.
    
    Args:
        orders_df: DataFrame with calculated order totals
        processing_date: Current processing date (YYYYMMDD format)
        
    Returns:
        Tuple of (validated_df, rejected_df)
    """
    # Calculate available credit
    orders_with_credit = orders_df.withColumn(
        "available_credit",
        (col("credit_limit") - col("current_balance")).cast("decimal(11,2)")
    )
    
    # Reject if total_amount > available_credit
    rejected_df = orders_with_credit.filter(
        col("total_amount") > col("available_credit")
    ).select(
        col("order_id"),
        col("customer_id"),
        lit(REJECTION_CODES['CREDIT_LIMIT_EXCEEDED']).alias("rejection_code"),
        lit(REJECTION_MESSAGES['CLE']).alias("rejection_reason"),
        lit(processing_date).alias("processing_date")
    )
    
    # Orders that pass credit limit validation
    validated_df = orders_with_credit.filter(
        col("total_amount") <= col("available_credit")
    )
    
    return (validated_df, rejected_df)


# ==============================================================================
# COMPLETE ORDER VALIDATION PIPELINE
# ==============================================================================
def process_orders(orders_df: DataFrame, customers_df: DataFrame,
                   products_df: DataFrame, pricing_rules_df: DataFrame,
                   processing_date: int) -> tuple:
    """
    Complete order validation and processing pipeline.
    
    Replicates COBOL paragraph flow:
        3100-VALIDATE-ORDER
            3200-VALIDATE-CUSTOMER
            3300-VALIDATE-PRODUCT
            3400-VALIDATE-QUANTITY
            3500-CALCULATE-ORDER-TOTALS
            3600-CHECK-CREDIT-LIMIT
            3700-WRITE-VALIDATED-ORDER or 3800-WRITE-REJECTED-ORDER
    
    Args:
        orders_df: DataFrame with order transactions
        customers_df: DataFrame with customer master records
        products_df: DataFrame with product catalog records
        pricing_rules_df: DataFrame with pricing rules
        processing_date: Current processing date (YYYYMMDD format)
        
    Returns:
        Tuple of (validated_orders_df, rejected_orders_df)
    """
    all_rejected_orders = []
    
    # Step 1: Validate Customer (3200-VALIDATE-CUSTOMER)
    validated_df, rejected_df = validate_customer(orders_df, customers_df, processing_date)
    all_rejected_orders.append(rejected_df)
    
    # Step 2: Validate Product (3300-VALIDATE-PRODUCT)
    validated_df, rejected_df = validate_product(validated_df, products_df, processing_date)
    all_rejected_orders.append(rejected_df)
    
    # Step 3: Validate Quantity (3400-VALIDATE-QUANTITY)
    validated_df, rejected_df = validate_quantity(validated_df, processing_date)
    all_rejected_orders.append(rejected_df)
    
    # Step 4: Calculate Order Totals (3500-CALCULATE-ORDER-TOTALS with 3510-APPLY-PRICING-RULES)
    validated_df = calculate_order_totals(validated_df, pricing_rules_df)
    
    # Step 5: Check Credit Limit (3600-CHECK-CREDIT-LIMIT)
    validated_df, rejected_df = check_credit_limit(validated_df, processing_date)
    all_rejected_orders.append(rejected_df)
    
    # Prepare validated orders output (3700-WRITE-VALIDATED-ORDER)
    validated_orders = validated_df.select(
        col("order_id"),
        col("customer_id"),
        col("customer_name"),
        col("product_id"),
        col("product_name"),
        col("quantity"),
        col("base_price").alias("unit_price"),
        col("subtotal"),
        col("discount_amount"),
        col("tax_amount"),
        col("total_amount"),
        col("profit_margin"),
        lit(processing_date).alias("processing_date")
    )
    
    # Combine all rejected orders (3800-WRITE-REJECTED-ORDER)
    rejected_orders = all_rejected_orders[0]
    for rejected in all_rejected_orders[1:]:
        rejected_orders = rejected_orders.union(rejected)
    
    return (validated_orders, rejected_orders)


# ==============================================================================
# MODULE EXPORTS
# ==============================================================================
__all__ = [
    'validate_customer',
    'validate_product',
    'validate_quantity',
    'apply_pricing_rules',
    'calculate_order_totals',
    'check_credit_limit',
    'process_orders',
    'REJECTION_CODES',
    'REJECTION_MESSAGES'
]
