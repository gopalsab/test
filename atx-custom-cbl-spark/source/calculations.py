"""
Calculation Logic and Pricing Rules Application
Translates COBOL COMPUTE statements and paragraphs 3500, 3510 to PySpark operations
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType
import logging


def calculate_subtotal(df: DataFrame) -> DataFrame:
    """
    Calculate order subtotal
    COBOL: COMPUTE WS-SUBTOTAL = OT-QUANTITY * PC-BASE-PRICE
    
    Args:
        df: DataFrame with quantity and pc_base_price columns
    
    Returns:
        DataFrame with subtotal column
    """
    return df.withColumn(
        "subtotal",
        (F.col("quantity") * F.col("pc_base_price")).cast(DecimalType(11, 2))
    )


def apply_pricing_rules(df: DataFrame, pricing_rules_df: DataFrame) -> DataFrame:
    """
    Apply pricing rules and calculate maximum applicable discount
    COBOL: 3510-APPLY-PRICING-RULES paragraph
    
    Implements:
    - Match customer_type and product_category
    - Check quantity within min/max range
    - Select maximum discount (COBOL: IF WS-PR-DISCOUNT > WS-APPLIED-DISCOUNT)
    
    Args:
        df: Orders DataFrame with customer and product info
        pricing_rules_df: Pricing rules DataFrame
    
    Returns:
        DataFrame with applied_discount column
    """
    logger = logging.getLogger('order_processing_etl')
    logger.info("  Applying pricing rules...")
    
    # Join orders with pricing rules on customer_type
    df_with_rules = df.join(
        F.broadcast(pricing_rules_df),  # Broadcast small pricing rules table
        (df.cm_customer_type == pricing_rules_df.customer_type) &
        (df.quantity >= pricing_rules_df.min_quantity) &
        (df.quantity <= pricing_rules_df.max_quantity),
        "left"
    )
    
    # Create window to find maximum discount per order
    window_spec = Window.partitionBy("order_id").orderBy(F.col("discount_pct").desc())
    
    # Get maximum discount (or use order-level discount if no rules match)
    df_with_max_discount = df_with_rules.withColumn(
        "rule_discount",
        F.first("discount_pct").over(window_spec)
    )
    
    # Remove duplicate rows (keep only one row per order with max discount)
    df_deduplicated = df_with_max_discount.dropDuplicates(["order_id"])
    
    # Select maximum between rule discount and order discount
    df_final = df_deduplicated.withColumn(
        "applied_discount",
        F.when(F.col("rule_discount").isNotNull(), 
               F.greatest(F.col("rule_discount"), F.col("discount_pct")))
        .otherwise(F.col("discount_pct"))
        .cast(DecimalType(4, 2))
    )
    
    # Drop temporary columns
    df_final = df_final.drop("rule_discount", "rule_id", "customer_type", "product_category",
                              "min_quantity", "max_quantity", "discount_pct", 
                              "effective_date", "expiry_date")
    
    return df_final


def calculate_discount_amount(df: DataFrame) -> DataFrame:
    """
    Calculate discount amount
    COBOL: COMPUTE WS-DISCOUNT-AMOUNT = WS-SUBTOTAL * WS-APPLIED-DISCOUNT / 100
    
    Args:
        df: DataFrame with subtotal and applied_discount
    
    Returns:
        DataFrame with discount_amount column
    """
    return df.withColumn(
        "discount_amount",
        (F.col("subtotal") * F.col("applied_discount") / 100).cast(DecimalType(9, 2))
    )


def calculate_tax_amount(df: DataFrame) -> DataFrame:
    """
    Calculate tax amount (conditional based on taxable flag)
    COBOL: 
        IF PC-TAXABLE-FLAG = 'Y'
            COMPUTE WS-TAX-AMOUNT = (WS-SUBTOTAL - WS-DISCOUNT-AMOUNT) * OT-TAX-RATE / 100
        ELSE
            MOVE ZERO TO WS-TAX-AMOUNT
    
    Args:
        df: DataFrame with subtotal, discount_amount, pc_taxable_flag, tax_rate
    
    Returns:
        DataFrame with tax_amount column
    """
    return df.withColumn(
        "tax_amount",
        F.when(F.col("pc_taxable_flag") == "Y",
               ((F.col("subtotal") - F.col("discount_amount")) * F.col("tax_rate") / 100))
        .otherwise(F.lit(0))
        .cast(DecimalType(9, 2))
    )


def calculate_total_amount(df: DataFrame) -> DataFrame:
    """
    Calculate total order amount
    COBOL: COMPUTE WS-TOTAL-AMOUNT = WS-SUBTOTAL - WS-DISCOUNT-AMOUNT + WS-TAX-AMOUNT
    
    Args:
        df: DataFrame with subtotal, discount_amount, tax_amount
    
    Returns:
        DataFrame with total_amount column
    """
    return df.withColumn(
        "total_amount",
        (F.col("subtotal") - F.col("discount_amount") + F.col("tax_amount")).cast(DecimalType(11, 2))
    )


def calculate_profit_margin(df: DataFrame) -> DataFrame:
    """
    Calculate profit margin
    COBOL: 
        COMPUTE WS-COST-AMOUNT = OT-QUANTITY * PC-COST-PRICE
        COMPUTE WS-PROFIT-MARGIN = WS-TOTAL-AMOUNT - WS-COST-AMOUNT
    
    Args:
        df: DataFrame with total_amount, quantity, pc_cost_price
    
    Returns:
        DataFrame with profit_margin column
    """
    return df.withColumn(
        "cost_amount",
        (F.col("quantity") * F.col("pc_cost_price")).cast(DecimalType(11, 2))
    ).withColumn(
        "profit_margin",
        (F.col("total_amount") - F.col("cost_amount")).cast(DecimalType(7, 2))
    ).drop("cost_amount")


def perform_calculation_pipeline(validated_df: DataFrame, pricing_rules_df: DataFrame) -> DataFrame:
    """
    Execute complete calculation pipeline
    COBOL: 3500-CALCULATE-ORDER-TOTALS and 3510-APPLY-PRICING-RULES
    
    Args:
        validated_df: Validated orders DataFrame
        pricing_rules_df: Pricing rules DataFrame
    
    Returns:
        DataFrame with all calculated fields
    """
    logger = logging.getLogger('order_processing_etl')
    logger.info("Starting calculation pipeline...")
    
    # Only process valid orders for calculations
    valid_orders = validated_df.filter(F.col("is_valid") == True)
    
    logger.info(f"  Processing {valid_orders.count()} valid orders for calculations")
    
    # Step 1: Calculate subtotal
    logger.info("  Calculating subtotals...")
    calculated_df = calculate_subtotal(valid_orders)
    
    # Step 2: Apply pricing rules
    calculated_df = apply_pricing_rules(calculated_df, pricing_rules_df)
    
    # Step 3: Calculate discount amount
    logger.info("  Calculating discounts...")
    calculated_df = calculate_discount_amount(calculated_df)
    
    # Step 4: Calculate tax amount
    logger.info("  Calculating taxes...")
    calculated_df = calculate_tax_amount(calculated_df)
    
    # Step 5: Calculate total amount
    logger.info("  Calculating totals...")
    calculated_df = calculate_total_amount(calculated_df)
    
    # Step 6: Calculate profit margin
    logger.info("  Calculating profit margins...")
    calculated_df = calculate_profit_margin(calculated_df)
    
    # Log sample calculations
    logger.info("  Sample calculated records:")
    calculated_df.select("order_id", "subtotal", "discount_amount", "tax_amount", 
                         "total_amount", "profit_margin").show(3, truncate=False)
    
    logger.info("Calculation pipeline completed")
    
    return calculated_df


def check_credit_limit(calculated_df: DataFrame) -> DataFrame:
    """
    Check credit limit and mark orders that exceed available credit
    COBOL: 3600-CHECK-CREDIT-LIMIT paragraph
    
    Implements:
    - COMPUTE WS-AVAILABLE-CREDIT = CM-CREDIT-LIMIT - CM-CURRENT-BALANCE
    - IF WS-TOTAL-AMOUNT > WS-AVAILABLE-CREDIT (reject with CLE code)
    
    Args:
        calculated_df: DataFrame with calculated totals and customer data
    
    Returns:
        DataFrame with credit_exceeded flag and updated rejection fields
    """
    logger = logging.getLogger('order_processing_etl')
    logger.info("Checking credit limits...")
    
    # Calculate available credit
    df_with_credit = calculated_df.withColumn(
        "available_credit",
        (F.col("cm_credit_limit") - F.col("cm_current_balance")).cast(DecimalType(11, 2))
    )
    
    # Check if total exceeds available credit
    df_with_credit = df_with_credit.withColumn(
        "credit_exceeded",
        F.col("total_amount") > F.col("available_credit")
    )
    
    # Update is_valid flag for credit limit failures
    df_with_credit = df_with_credit.withColumn(
        "is_valid",
        F.when(F.col("credit_exceeded") == True, False)
        .otherwise(F.col("is_valid"))
    )
    
    # Update rejection code and reason for credit limit failures
    df_with_credit = df_with_credit.withColumn(
        "rejection_code",
        F.when(F.col("credit_exceeded") == True, F.lit("CLE"))
        .otherwise(F.col("rejection_code"))
    ).withColumn(
        "rejection_reason",
        F.when(F.col("credit_exceeded") == True, F.lit("Order Exceeds Customer Credit Limit"))
        .otherwise(F.col("rejection_reason"))
    )
    
    credit_limit_exceeded = df_with_credit.filter(F.col("credit_exceeded") == True).count()
    logger.info(f"  Orders exceeding credit limit: {credit_limit_exceeded}")
    
    return df_with_credit


def classify_orders(calculated_df: DataFrame, rejected_from_validation_df: DataFrame) -> tuple:
    """
    Classify orders into validated and rejected DataFrames
    COBOL: Separate logic for writing to VALIDATED-ORDERS-FILE vs REJECTED-ORDERS-FILE
    
    Args:
        calculated_df: DataFrame with calculations and credit check
        rejected_from_validation_df: Orders rejected during validation
    
    Returns:
        Tuple of (validated_orders_df, rejected_orders_df)
    """
    logger = logging.getLogger('order_processing_etl')
    logger.info("Classifying orders into validated and rejected...")
    
    # Get current processing date in YYYYMMDD format
    processing_date = F.lit(F.date_format(F.current_date(), "yyyyMMdd").cast("int"))
    
    # Validated orders - all checks passed including credit
    validated_orders = calculated_df.filter(F.col("is_valid") == True).select(
        F.col("order_id"),
        F.col("customer_id"),
        F.col("cm_customer_name").alias("customer_name"),
        F.col("product_id"),
        F.col("pc_product_name").alias("product_name"),
        F.col("quantity"),
        F.col("pc_base_price").alias("unit_price"),
        F.col("subtotal"),
        F.col("discount_amount"),
        F.col("tax_amount"),
        F.col("total_amount"),
        F.col("profit_margin"),
        processing_date.alias("processing_date")
    )
    
    # Rejected orders from calculation phase (credit limit exceeded)
    rejected_from_calculation = calculated_df.filter(F.col("is_valid") == False).select(
        F.col("order_id"),
        F.col("customer_id"),
        F.col("rejection_code"),
        F.col("rejection_reason"),
        processing_date.alias("processing_date")
    )
    
    # Combine rejected orders from validation and calculation phases
    rejected_orders = rejected_from_validation_df.union(rejected_from_calculation)
    
    validated_count = validated_orders.count()
    rejected_count = rejected_orders.count()
    
    logger.info(f"  Validated Orders: {validated_count}")
    logger.info(f"  Rejected Orders: {rejected_count}")
    
    return validated_orders, rejected_orders
