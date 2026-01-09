"""
PySpark Business Logic Module - SIMPLIFIED FOR DEMO
====================================================
Converts COBOL PROCEDURE DIVISION logic to PySpark DataFrame operations.

COBOL Paragraphs Implemented:
- 3200-VALIDATE-CUSTOMER
- 3300-VALIDATE-PRODUCT  
- 3400-VALIDATE-QUANTITY
- 3500-CALCULATE-ORDER-TOTALS
- 3510-APPLY-PRICING-RULES
- 3600-CHECK-CREDIT-LIMIT

Author: Migration Team
Date: 2026-01-09
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, lit, when, greatest


# Rejection codes and messages (from COBOL WORKING-STORAGE)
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
def validate_customer(orders_df, customers_df, processing_date):
    """Validate customer existence and active status (COBOL: 3200-VALIDATE-CUSTOMER)."""
    
    # LEFT JOIN to check customer existence
    joined = orders_df.alias("o").join(
        customers_df.alias("c"),
        col("o.customer_id") == col("c.customer_id"),
        "left"
    )
    
    # Reject: Customer not found
    rejected_not_found = joined.filter(col("c.customer_id").isNull()).select(
        col("o.order_id"),
        col("o.customer_id"),
        lit(REJECTION_CODES['CUSTOMER_NOT_FOUND']).alias("rejection_code"),
        lit(REJECTION_MESSAGES['CNF']).alias("rejection_reason"),
        lit(processing_date).alias("processing_date")
    )
    
    # Reject: Customer inactive
    rejected_inactive = joined.filter(
        col("c.customer_id").isNotNull() & (col("c.status") != 'A')
    ).select(
        col("o.order_id"),
        col("o.customer_id"),
        lit(REJECTION_CODES['INACTIVE_CUSTOMER']).alias("rejection_code"),
        lit(REJECTION_MESSAGES['IAC']).alias("rejection_reason"),
        lit(processing_date).alias("processing_date")
    )
    
    # Validated orders
    validated = joined.filter(
        col("c.customer_id").isNotNull() & (col("c.status") == 'A')
    ).select(
        col("o.*"),
        col("c.customer_name"),
        col("c.customer_type"),
        col("c.credit_limit"),
        col("c.current_balance"),
        col("c.discount_tier")
    )
    
    return (validated, rejected_not_found.union(rejected_inactive))


# ==============================================================================
# PARAGRAPH 3300-VALIDATE-PRODUCT
# ==============================================================================
def validate_product(orders_df, products_df, processing_date):
    """Validate product existence, status, and stock (COBOL: 3300-VALIDATE-PRODUCT)."""
    
    # LEFT JOIN to check product existence
    joined = orders_df.alias("o").join(
        products_df.alias("p"),
        col("o.product_id") == col("p.product_id"),
        "left"
    )
    
    # Reject: Product not found
    rejected_not_found = joined.filter(col("p.product_id").isNull()).select(
        col("o.order_id"),
        col("o.customer_id"),
        lit(REJECTION_CODES['PRODUCT_NOT_FOUND']).alias("rejection_code"),
        lit(REJECTION_MESSAGES['PNF']).alias("rejection_reason"),
        lit(processing_date).alias("processing_date")
    )
    
    # Reject: Product inactive
    rejected_inactive = joined.filter(
        col("p.product_id").isNotNull() & (col("p.status") != 'A')
    ).select(
        col("o.order_id"),
        col("o.customer_id"),
        lit(REJECTION_CODES['PRODUCT_INACTIVE']).alias("rejection_code"),
        lit(REJECTION_MESSAGES['PIA']).alias("rejection_reason"),
        lit(processing_date).alias("processing_date")
    )
    
    # Reject: Insufficient stock
    rejected_stock = joined.filter(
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
    
    # Validated orders
    validated = joined.filter(
        col("p.product_id").isNotNull() & 
        (col("p.status") == 'A') &
        (col("o.quantity") <= col("p.stock_quantity"))
    ).select(
        col("o.*"),
        col("p.product_name"),
        col("p.category_code"),
        col("p.base_price"),
        col("p.cost_price"),
        col("p.stock_quantity"),
        col("p.taxable_flag")
    )
    
    return (validated, rejected_not_found.union(rejected_inactive).union(rejected_stock))


# ==============================================================================
# PARAGRAPH 3400-VALIDATE-QUANTITY
# ==============================================================================
def validate_quantity(orders_df, processing_date):
    """Validate quantity is greater than zero (COBOL: 3400-VALIDATE-QUANTITY)."""
    
    # Reject: Invalid quantity
    rejected = orders_df.filter(col("quantity") <= 0).select(
        col("order_id"),
        col("customer_id"),
        lit(REJECTION_CODES['INVALID_QUANTITY']).alias("rejection_code"),
        lit(REJECTION_MESSAGES['IQT']).alias("rejection_reason"),
        lit(processing_date).alias("processing_date")
    )
    
    # Validated orders
    validated = orders_df.filter(col("quantity") > 0)
    
    return (validated, rejected)


# ==============================================================================
# PARAGRAPH 3510-APPLY-PRICING-RULES
# ==============================================================================
def apply_pricing_rules(orders_df, pricing_rules_df):
    """Apply volume-based discount rules (COBOL: 3510-APPLY-PRICING-RULES)."""
    
    # Join orders with pricing rules
    joined = orders_df.alias("o").join(
        pricing_rules_df.alias("pr"),
        (col("o.customer_type") == col("pr.customer_type")) &
        (col("o.category_code") == col("pr.product_category")) &
        (col("o.quantity") >= col("pr.min_quantity")) &
        (col("o.quantity") <= col("pr.max_quantity")),
        "left"
    )
    
    # Apply the higher discount (order discount or pricing rule discount)
    result = joined.withColumn(
        "applied_discount",
        when(
            col("pr.discount_pct").isNotNull(),
            greatest(col("o.discount_pct"), col("pr.discount_pct"))
        ).otherwise(col("o.discount_pct"))
    ).select(col("o.*"), col("applied_discount")).dropDuplicates(["order_id"])
    
    return result


# ==============================================================================
# PARAGRAPH 3500-CALCULATE-ORDER-TOTALS
# ==============================================================================
def calculate_order_totals(orders_df, pricing_rules_df):
    """Calculate subtotal, discount, tax, total, profit (COBOL: 3500-CALCULATE-ORDER-TOTALS)."""
    
    # Apply pricing rules first
    orders = apply_pricing_rules(orders_df, pricing_rules_df)
    
    # Subtotal = quantity * base_price
    orders = orders.withColumn("subtotal", (col("quantity") * col("base_price")).cast("decimal(11,2)"))
    
    # Discount amount = subtotal * applied_discount / 100
    orders = orders.withColumn("discount_amount", (col("subtotal") * col("applied_discount") / 100.0).cast("decimal(9,2)"))
    
    # Tax amount = (subtotal - discount) * tax_rate / 100 if taxable
    orders = orders.withColumn("tax_amount",
        when(col("taxable_flag") == 'Y', 
             ((col("subtotal") - col("discount_amount")) * col("tax_rate") / 100.0)
        ).otherwise(lit(0.0)).cast("decimal(9,2)")
    )
    
    # Total amount = subtotal - discount + tax
    orders = orders.withColumn("total_amount", (col("subtotal") - col("discount_amount") + col("tax_amount")).cast("decimal(11,2)"))
    
    # Cost amount = quantity * cost_price
    orders = orders.withColumn("cost_amount", (col("quantity") * col("cost_price")).cast("decimal(11,2)"))
    
    # Profit margin = total_amount - cost_amount
    orders = orders.withColumn("profit_margin", (col("total_amount") - col("cost_amount")).cast("decimal(7,2)"))
    
    return orders


# ==============================================================================
# PARAGRAPH 3600-CHECK-CREDIT-LIMIT
# ==============================================================================
def check_credit_limit(orders_df, processing_date):
    """Validate order doesn't exceed available credit (COBOL: 3600-CHECK-CREDIT-LIMIT)."""
    
    # Calculate available credit
    orders = orders_df.withColumn("available_credit", (col("credit_limit") - col("current_balance")).cast("decimal(11,2)"))
    
    # Reject: Credit limit exceeded
    rejected = orders.filter(col("total_amount") > col("available_credit")).select(
        col("order_id"),
        col("customer_id"),
        lit(REJECTION_CODES['CREDIT_LIMIT_EXCEEDED']).alias("rejection_code"),
        lit(REJECTION_MESSAGES['CLE']).alias("rejection_reason"),
        lit(processing_date).alias("processing_date")
    )
    
    # Validated orders
    validated = orders.filter(col("total_amount") <= col("available_credit"))
    
    return (validated, rejected)


# ==============================================================================
# COMPLETE ORDER VALIDATION PIPELINE
# ==============================================================================
def process_orders(orders_df, customers_df, products_df, pricing_rules_df, processing_date):
    """
    Complete order validation pipeline (COBOL: 3100-VALIDATE-ORDER).
    
    Sequential validation flow:
        3200-VALIDATE-CUSTOMER
        3300-VALIDATE-PRODUCT
        3400-VALIDATE-QUANTITY
        3500-CALCULATE-ORDER-TOTALS
        3600-CHECK-CREDIT-LIMIT
    """
    all_rejected = []
    
    # 3200-VALIDATE-CUSTOMER
    validated, rejected = validate_customer(orders_df, customers_df, processing_date)
    all_rejected.append(rejected)
    
    # 3300-VALIDATE-PRODUCT
    validated, rejected = validate_product(validated, products_df, processing_date)
    all_rejected.append(rejected)
    
    # 3400-VALIDATE-QUANTITY
    validated, rejected = validate_quantity(validated, processing_date)
    all_rejected.append(rejected)
    
    # 3500-CALCULATE-ORDER-TOTALS (includes 3510-APPLY-PRICING-RULES)
    validated = calculate_order_totals(validated, pricing_rules_df)
    
    # 3600-CHECK-CREDIT-LIMIT
    validated, rejected = check_credit_limit(validated, processing_date)
    all_rejected.append(rejected)
    
    # Prepare validated orders output
    validated_orders = validated.select(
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
    
    # Combine all rejected orders
    rejected_orders = all_rejected[0]
    for rejected in all_rejected[1:]:
        rejected_orders = rejected_orders.union(rejected)
    
    return (validated_orders, rejected_orders)

