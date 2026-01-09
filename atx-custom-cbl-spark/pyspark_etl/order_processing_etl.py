#!/usr/bin/env python3
"""
Order Processing ETL - COBOL to PySpark Migration
Migrated from A06ET01 COBOL program

Purpose: Process customer orders, validate data, calculate totals,
         apply business rules, and generate reports
         
Input Files: CUSTOMER-MASTER, ORDER-TRANSACTIONS, PRODUCT-CATALOG, PRICING-RULES
Output Files: VALIDATED-ORDERS, REJECTED-ORDERS, SUMMARY-REPORT
"""

import sys
import logging
from datetime import datetime
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, when, substring, trim, concat_ws,
    sum as spark_sum, count as spark_count, max as spark_max,
    row_number, coalesce
)
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType,
    DecimalType, IntegerType, DateType
)
from pyspark.sql.window import Window

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


# ============================================================================
# SCHEMA DEFINITIONS - Mapping COBOL DATA DIVISION to PySpark Schemas
# ============================================================================

def get_customer_master_schema():
    """
    Schema for CUSTOMER-MASTER-RECORD
    Maps COBOL PIC clauses to Spark types:
    - PIC 9(10) -> LongType for customer_id
    - PIC X(n) -> StringType for text fields
    - PIC 9(9)V99 -> DecimalType(11,2) for currency
    - PIC 9(2) -> IntegerType for discount_tier
    - PIC 9(7) -> IntegerType for loyalty_points
    """
    return StructType([
        StructField("customer_id", LongType(), False),
        StructField("customer_name", StringType(), True),
        StructField("customer_type", StringType(), True),
        StructField("credit_limit", DecimalType(11, 2), True),
        StructField("current_balance", DecimalType(11, 2), True),
        StructField("discount_tier", IntegerType(), True),
        StructField("status", StringType(), True),
        StructField("region_code", StringType(), True),
        StructField("last_order_date", StringType(), True),
        StructField("loyalty_points", IntegerType(), True)
    ])


def get_order_transaction_schema():
    """
    Schema for ORDER-TRANSACTION-RECORD
    Maps COBOL PIC clauses to Spark types:
    - PIC 9(12) -> LongType for order_id
    - PIC 9(10) -> LongType for customer_id
    - PIC X(15) -> StringType for product_id
    - PIC 9(5) -> IntegerType for quantity
    - PIC 9(7)V99 -> DecimalType(9,2) for unit_price
    - PIC 9(2)V99 -> DecimalType(4,2) for percentages
    """
    return StructType([
        StructField("order_id", LongType(), False),
        StructField("customer_id", LongType(), False),
        StructField("order_date", StringType(), True),
        StructField("order_time", StringType(), True),
        StructField("product_id", StringType(), False),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DecimalType(9, 2), True),
        StructField("discount_pct", DecimalType(4, 2), True),
        StructField("tax_rate", DecimalType(4, 2), True),
        StructField("shipping_method", StringType(), True),
        StructField("priority_flag", StringType(), True),
        StructField("sales_channel", StringType(), True),
        StructField("promo_code", StringType(), True)
    ])


def get_product_catalog_schema():
    """
    Schema for PRODUCT-CATALOG-RECORD
    Maps COBOL PIC clauses to Spark types:
    - PIC X(15) -> StringType for product_id
    - PIC 9(7)V99 -> DecimalType(9,2) for prices
    - PIC 9(7) -> IntegerType for stock_quantity
    - PIC 9(5)V99 -> DecimalType(7,2) for weight
    """
    return StructType([
        StructField("product_id", StringType(), False),
        StructField("product_name", StringType(), True),
        StructField("category_code", StringType(), True),
        StructField("base_price", DecimalType(9, 2), True),
        StructField("cost_price", DecimalType(9, 2), True),
        StructField("stock_quantity", IntegerType(), True),
        StructField("reorder_level", IntegerType(), True),
        StructField("weight", DecimalType(7, 2), True),
        StructField("taxable_flag", StringType(), True),
        StructField("status", StringType(), True)
    ])


def get_pricing_rules_schema():
    """
    Schema for PRICING-RULES-RECORD
    Maps COBOL PIC clauses to Spark types:
    - PIC 9(5) -> IntegerType for rule_id and quantities
    - PIC X(2) -> StringType for customer_type
    - PIC 9(2)V99 -> DecimalType(4,2) for discount_pct
    - PIC 9(8) -> StringType for dates (YYYYMMDD format)
    """
    return StructType([
        StructField("rule_id", IntegerType(), False),
        StructField("customer_type", StringType(), True),
        StructField("product_category", StringType(), True),
        StructField("min_quantity", IntegerType(), True),
        StructField("max_quantity", IntegerType(), True),
        StructField("discount_pct", DecimalType(4, 2), True),
        StructField("effective_date", StringType(), True),
        StructField("expiry_date", StringType(), True)
    ])


# ============================================================================
# DATA LOADING FUNCTIONS - Fixed-Width File Parsing
# ============================================================================

def load_customers(spark, input_path):
    """
    Load CUSTOMER-MASTER-FILE (CUSTMAST.DAT)
    Parses fixed-width format based on COBOL record layout:
    
    Position Layout (from COBOL DATA DIVISION):
    1-10:    CM-CUSTOMER-ID           PIC 9(10)
    11-60:   CM-CUSTOMER-NAME         PIC X(50)
    61-62:   CM-CUSTOMER-TYPE         PIC X(2)
    63-73:   CM-CREDIT-LIMIT          PIC 9(9)V99  (11 chars, implied decimal)
    74-84:   CM-CURRENT-BALANCE       PIC 9(9)V99  (11 chars, implied decimal)
    85-86:   CM-DISCOUNT-TIER         PIC 9(2)
    87:      CM-STATUS                PIC X(1)
    88-90:   CM-REGION-CODE           PIC X(3)
    91-98:   CM-LAST-ORDER-DATE       PIC 9(8)
    99-105:  CM-LOYALTY-POINTS        PIC 9(7)
    """
    try:
        logger.info(f"Loading customer master file from {input_path}/CUSTMAST.DAT")
        
        # Read as text file
        raw_df = spark.read.text(f"{input_path}/CUSTMAST.DAT")
        
        # Parse fixed-width fields using substring (1-based indexing in Spark SQL)
        customers_df = raw_df.select(
            substring(col("value"), 1, 10).cast(LongType()).alias("customer_id"),
            trim(substring(col("value"), 11, 50)).alias("customer_name"),
            trim(substring(col("value"), 61, 2)).alias("customer_type"),
            # Credit limit: extract 11 chars and divide by 100 for implied decimal
            (substring(col("value"), 63, 11).cast(DecimalType(11, 0)) / 100).cast(DecimalType(11, 2)).alias("credit_limit"),
            (substring(col("value"), 74, 11).cast(DecimalType(11, 0)) / 100).cast(DecimalType(11, 2)).alias("current_balance"),
            substring(col("value"), 85, 2).cast(IntegerType()).alias("discount_tier"),
            trim(substring(col("value"), 87, 1)).alias("status"),
            trim(substring(col("value"), 88, 3)).alias("region_code"),
            trim(substring(col("value"), 91, 8)).alias("last_order_date"),
            substring(col("value"), 99, 7).cast(IntegerType()).alias("loyalty_points")
        )
        
        logger.info(f"Loaded {customers_df.count()} customer records")
        return customers_df
        
    except Exception as e:
        logger.error(f"Error loading customer master file: {str(e)}")
        raise


def load_orders(spark, input_path):
    """
    Load ORDER-TRANS-FILE (ORDTRANS.DAT)
    Parses fixed-width format based on COBOL record layout:
    
    Position Layout:
    1-12:    OT-ORDER-ID              PIC 9(12)
    13-22:   OT-CUSTOMER-ID           PIC 9(10)
    23-30:   OT-ORDER-DATE            PIC 9(8)
    31-36:   OT-ORDER-TIME            PIC 9(6)
    37-51:   OT-PRODUCT-ID            PIC X(15)
    52-56:   OT-QUANTITY              PIC 9(5)
    57-65:   OT-UNIT-PRICE            PIC 9(7)V99  (9 chars, implied decimal)
    66-69:   OT-DISCOUNT-PCT          PIC 9(2)V99  (4 chars, implied decimal)
    70-73:   OT-TAX-RATE              PIC 9(2)V99  (4 chars, implied decimal)
    74-75:   OT-SHIPPING-METHOD       PIC X(2)
    76:      OT-PRIORITY-FLAG         PIC X(1)
    77-79:   OT-SALES-CHANNEL         PIC X(3)
    80-89:   OT-PROMO-CODE            PIC X(10)
    """
    try:
        logger.info(f"Loading order transaction file from {input_path}/ORDTRANS.DAT")
        
        raw_df = spark.read.text(f"{input_path}/ORDTRANS.DAT")
        
        orders_df = raw_df.select(
            substring(col("value"), 1, 12).cast(LongType()).alias("order_id"),
            substring(col("value"), 13, 10).cast(LongType()).alias("customer_id"),
            trim(substring(col("value"), 23, 8)).alias("order_date"),
            trim(substring(col("value"), 31, 6)).alias("order_time"),
            trim(substring(col("value"), 37, 15)).alias("product_id"),
            substring(col("value"), 52, 5).cast(IntegerType()).alias("quantity"),
            (substring(col("value"), 57, 9).cast(DecimalType(9, 0)) / 100).cast(DecimalType(9, 2)).alias("unit_price"),
            (substring(col("value"), 66, 4).cast(DecimalType(4, 0)) / 100).cast(DecimalType(4, 2)).alias("discount_pct"),
            (substring(col("value"), 70, 4).cast(DecimalType(4, 0)) / 100).cast(DecimalType(4, 2)).alias("tax_rate"),
            trim(substring(col("value"), 74, 2)).alias("shipping_method"),
            trim(substring(col("value"), 76, 1)).alias("priority_flag"),
            trim(substring(col("value"), 77, 3)).alias("sales_channel"),
            trim(substring(col("value"), 80, 10)).alias("promo_code")
        )
        
        logger.info(f"Loaded {orders_df.count()} order transaction records")
        return orders_df
        
    except Exception as e:
        logger.error(f"Error loading order transaction file: {str(e)}")
        raise


def load_products(spark, input_path):
    """
    Load PRODUCT-CATALOG-FILE (PRODCAT.DAT)
    Parses fixed-width format based on COBOL record layout:
    
    Position Layout:
    1-15:    PC-PRODUCT-ID            PIC X(15)
    16-75:   PC-PRODUCT-NAME          PIC X(60)
    76-80:   PC-CATEGORY-CODE         PIC X(5)
    81-89:   PC-BASE-PRICE            PIC 9(7)V99  (9 chars, implied decimal)
    90-98:   PC-COST-PRICE            PIC 9(7)V99  (9 chars, implied decimal)
    99-105:  PC-STOCK-QUANTITY        PIC 9(7)
    106-110: PC-REORDER-LEVEL         PIC 9(5)
    111-117: PC-WEIGHT                PIC 9(5)V99  (7 chars, implied decimal)
    118:     PC-TAXABLE-FLAG          PIC X(1)
    119:     PC-STATUS                PIC X(1)
    """
    try:
        logger.info(f"Loading product catalog file from {input_path}/PRODCAT.DAT")
        
        raw_df = spark.read.text(f"{input_path}/PRODCAT.DAT")
        
        products_df = raw_df.select(
            trim(substring(col("value"), 1, 15)).alias("product_id"),
            trim(substring(col("value"), 16, 60)).alias("product_name"),
            trim(substring(col("value"), 76, 5)).alias("category_code"),
            (substring(col("value"), 81, 9).cast(DecimalType(9, 0)) / 100).cast(DecimalType(9, 2)).alias("base_price"),
            (substring(col("value"), 90, 9).cast(DecimalType(9, 0)) / 100).cast(DecimalType(9, 2)).alias("cost_price"),
            substring(col("value"), 99, 7).cast(IntegerType()).alias("stock_quantity"),
            substring(col("value"), 106, 5).cast(IntegerType()).alias("reorder_level"),
            (substring(col("value"), 111, 7).cast(DecimalType(7, 0)) / 100).cast(DecimalType(7, 2)).alias("weight"),
            trim(substring(col("value"), 118, 1)).alias("taxable_flag"),
            trim(substring(col("value"), 119, 1)).alias("status")
        )
        
        logger.info(f"Loaded {products_df.count()} product catalog records")
        return products_df
        
    except Exception as e:
        logger.error(f"Error loading product catalog file: {str(e)}")
        raise


def load_pricing_rules(spark, input_path):
    """
    Load PRICING-RULES-FILE (PRICERULE.DAT)
    Parses fixed-width format based on COBOL record layout:
    
    Position Layout:
    1-5:     PR-RULE-ID               PIC 9(5)
    6-7:     PR-CUSTOMER-TYPE         PIC X(2)
    8-12:    PR-PRODUCT-CATEGORY      PIC X(5)
    13-17:   PR-MIN-QUANTITY          PIC 9(5)
    18-22:   PR-MAX-QUANTITY          PIC 9(5)
    23-26:   PR-DISCOUNT-PCT          PIC 9(2)V99  (4 chars, implied decimal)
    27-34:   PR-EFFECTIVE-DATE        PIC 9(8)
    35-42:   PR-EXPIRY-DATE           PIC 9(8)
    """
    try:
        logger.info(f"Loading pricing rules file from {input_path}/PRICERULE.DAT")
        
        raw_df = spark.read.text(f"{input_path}/PRICERULE.DAT")
        
        pricing_rules_df = raw_df.select(
            substring(col("value"), 1, 5).cast(IntegerType()).alias("rule_id"),
            trim(substring(col("value"), 6, 2)).alias("customer_type"),
            trim(substring(col("value"), 8, 5)).alias("product_category"),
            substring(col("value"), 13, 5).cast(IntegerType()).alias("min_quantity"),
            substring(col("value"), 18, 5).cast(IntegerType()).alias("max_quantity"),
            (substring(col("value"), 23, 4).cast(DecimalType(4, 0)) / 100).cast(DecimalType(4, 2)).alias("discount_pct"),
            trim(substring(col("value"), 27, 8)).alias("effective_date"),
            trim(substring(col("value"), 35, 8)).alias("expiry_date")
        )
        
        logger.info(f"Loaded {pricing_rules_df.count()} pricing rules records")
        return pricing_rules_df
        
    except Exception as e:
        logger.error(f"Error loading pricing rules file: {str(e)}")
        raise


# ============================================================================
# BUSINESS LOGIC FUNCTIONS - Validation, Calculation, and Processing
# ============================================================================

def validate_and_enrich_orders(orders_df, customers_df, products_df):
    """
    Validate and enrich orders with customer and product information
    Replicates COBOL INVALID KEY checks using left joins
    
    Performs:
    1. Left join with customer master on customer_id
    2. Left join with product catalog on product_id
    3. Adds validation flags for each join and business rule
    
    Validation checks (maps to COBOL 3200-VALIDATE-CUSTOMER and 3300-VALIDATE-PRODUCT):
    - customer_found: Customer exists in master file
    - customer_active: Customer status is 'A' (active)
    - product_found: Product exists in catalog
    - product_active: Product status is 'A' (active)
    - stock_sufficient: Order quantity <= available stock
    - quantity_valid: Quantity > 0
    """
    try:
        logger.info("Validating and enriching orders")
        
        # Left join with customers (replicates COBOL READ CUSTOMER-MASTER-FILE INVALID KEY)
        # Rename customer status column to avoid ambiguity with product status
        customers_df_renamed = customers_df.withColumnRenamed("status", "customer_status")
        
        enriched_df = orders_df.alias("o").join(
            customers_df_renamed.alias("c"),
            col("o.customer_id") == col("c.customer_id"),
            "left"
        ).drop(col("c.customer_id"))  # Drop duplicate customer_id column from customer table
        
        # Left join with products (replicates COBOL READ PRODUCT-CATALOG-FILE INVALID KEY)
        # Rename product status column to avoid ambiguity
        products_df_renamed = products_df.withColumnRenamed("status", "product_status")
        
        enriched_df = enriched_df.join(
            products_df_renamed.alias("p"),
            col("o.product_id") == col("p.product_id"),
            "left"
        ).drop(col("p.product_id"))  # Drop duplicate product_id column from product table
        
        # Add validation flags (replicates COBOL validation logic)
        enriched_df = enriched_df.withColumn(
            "customer_found",
            col("customer_name").isNotNull()
        ).withColumn(
            "customer_active",
            col("customer_status") == lit("A")
        ).withColumn(
            "product_found",
            col("product_name").isNotNull()
        ).withColumn(
            "product_active",
            col("product_status") == lit("A")
        ).withColumn(
            "stock_sufficient",
            col("quantity") <= col("stock_quantity")
        ).withColumn(
            "quantity_valid",
            col("quantity") > lit(0)
        )
        
        logger.info(f"Enriched {enriched_df.count()} orders with customer and product data")
        return enriched_df
        
    except Exception as e:
        logger.error(f"Error validating and enriching orders: {str(e)}")
        raise


def apply_pricing_rules_and_calculate(enriched_df, pricing_rules_df):
    """
    Apply pricing rules and calculate order totals
    Replicates COBOL 3500-CALCULATE-ORDER-TOTALS and 3510-APPLY-PRICING-RULES
    
    Performs:
    1. Join with pricing rules based on customer_type and quantity ranges
    2. Select maximum applicable discount using window functions
    3. Calculate subtotal, discount, tax, total, and profit margin
    
    Calculations (maps to COBOL WORKING-STORAGE calculation fields):
    - subtotal = quantity * base_price
    - discount_amount = subtotal * applied_discount_pct / 100
    - tax_amount = IF taxable_flag='Y' THEN (subtotal - discount_amount) * tax_rate / 100 ELSE 0
    - total_amount = subtotal - discount_amount + tax_amount
    - cost_amount = quantity * cost_price
    - profit_margin = total_amount - cost_amount
    """
    try:
        logger.info("Applying pricing rules and calculating totals")
        
        # Join with pricing rules - match on customer_type and quantity range
        # Replicates COBOL PERFORM VARYING PR-IDX logic
        df_with_rules = enriched_df.alias("e").join(
            pricing_rules_df.alias("pr"),
            (col("e.customer_type") == col("pr.customer_type")) &
            (col("e.quantity") >= col("pr.min_quantity")) &
            (col("e.quantity") <= col("pr.max_quantity")),
            "left"
        )
        
        # Select maximum discount for each order using window function
        # Replicates COBOL: IF WS-PR-DISCOUNT(PR-IDX) > WS-APPLIED-DISCOUNT
        window_spec = Window.partitionBy("e.order_id").orderBy(col("pr.discount_pct").desc())
        
        df_with_max_discount = df_with_rules.withColumn(
            "row_num",
            row_number().over(window_spec)
        ).filter(
            (col("row_num") == 1) | col("pr.discount_pct").isNull()
        ).drop("row_num")
        
        # Use the maximum of order discount or rule-based discount
        # Replicates COBOL: MOVE OT-DISCOUNT-PCT TO WS-APPLIED-DISCOUNT
        df_with_discount = df_with_max_discount.withColumn(
            "applied_discount_pct",
            coalesce(
                when(col("pr.discount_pct") > col("e.discount_pct"), col("pr.discount_pct"))
                .otherwise(col("e.discount_pct")),
                col("e.discount_pct"),
                lit(0)
            ).cast(DecimalType(4, 2))
        )
        
        # Calculate subtotal - Replicates: COMPUTE WS-SUBTOTAL = OT-QUANTITY * PC-BASE-PRICE
        df_calculated = df_with_discount.withColumn(
            "subtotal",
            (col("quantity") * col("base_price")).cast(DecimalType(11, 2))
        )
        
        # Calculate discount amount - Replicates: COMPUTE WS-DISCOUNT-AMOUNT = WS-SUBTOTAL * WS-APPLIED-DISCOUNT / 100
        df_calculated = df_calculated.withColumn(
            "discount_amount",
            (col("subtotal") * col("applied_discount_pct") / 100).cast(DecimalType(9, 2))
        )
        
        # Calculate tax amount - Replicates: IF PC-TAXABLE-FLAG = 'Y' COMPUTE WS-TAX-AMOUNT...
        df_calculated = df_calculated.withColumn(
            "tax_amount",
            when(
                col("taxable_flag") == lit("Y"),
                ((col("subtotal") - col("discount_amount")) * col("tax_rate") / 100)
            ).otherwise(lit(0)).cast(DecimalType(9, 2))
        )
        
        # Calculate total amount - Replicates: COMPUTE WS-TOTAL-AMOUNT = WS-SUBTOTAL - WS-DISCOUNT-AMOUNT + WS-TAX-AMOUNT
        df_calculated = df_calculated.withColumn(
            "total_amount",
            (col("subtotal") - col("discount_amount") + col("tax_amount")).cast(DecimalType(11, 2))
        )
        
        # Calculate cost amount - Replicates: COMPUTE WS-COST-AMOUNT = OT-QUANTITY * PC-COST-PRICE
        df_calculated = df_calculated.withColumn(
            "cost_amount",
            (col("quantity") * col("cost_price")).cast(DecimalType(11, 2))
        )
        
        # Calculate profit margin - Replicates: COMPUTE WS-PROFIT-MARGIN = WS-TOTAL-AMOUNT - WS-COST-AMOUNT
        df_calculated = df_calculated.withColumn(
            "profit_margin",
            (col("total_amount") - col("cost_amount")).cast(DecimalType(7, 2))
        )
        
        logger.info("Pricing rules applied and calculations completed")
        return df_calculated
        
    except Exception as e:
        logger.error(f"Error applying pricing rules and calculating: {str(e)}")
        raise


def check_credit_limit(df_calculated):
    """
    Check credit limit for each order
    Replicates COBOL 3600-CHECK-CREDIT-LIMIT
    
    Performs:
    1. Calculate available credit = credit_limit - current_balance
    2. Check if total_amount <= available_credit
    
    Replicates COBOL:
    - COMPUTE WS-AVAILABLE-CREDIT = CM-CREDIT-LIMIT - CM-CURRENT-BALANCE
    - IF WS-TOTAL-AMOUNT > WS-AVAILABLE-CREDIT
    """
    try:
        logger.info("Checking credit limits")
        
        # Calculate available credit - Replicates: COMPUTE WS-AVAILABLE-CREDIT
        df_with_credit = df_calculated.withColumn(
            "available_credit",
            (col("credit_limit") - col("current_balance")).cast(DecimalType(11, 2))
        )
        
        # Check if order is within credit limit - Replicates: IF WS-TOTAL-AMOUNT > WS-AVAILABLE-CREDIT
        df_with_credit = df_with_credit.withColumn(
            "credit_ok",
            col("total_amount") <= col("available_credit")
        )
        
        logger.info("Credit limit checks completed")
        return df_with_credit
        
    except Exception as e:
        logger.error(f"Error checking credit limit: {str(e)}")
        raise


def determine_final_status(df_with_credit):
    """
    Determine final validation status and rejection reasons
    Replicates COBOL rejection logic from procedures 3200, 3300, 3400, 3600
    
    Combines all validation flags to determine:
    - is_valid: Overall validation status
    - rejection_code: Three-letter code for rejection reason
    - rejection_reason: Descriptive message
    
    Rejection codes (maps to COBOL rejection handling):
    - CNF: Customer Not Found (COBOL: ADD 1 TO WS-CUSTOMER-NOT-FOUND)
    - IAC: Inactive Customer (COBOL: ADD 1 TO WS-INACTIVE-CUSTOMER)
    - PNF: Product Not Found (COBOL: ADD 1 TO WS-PRODUCT-NOT-FOUND)
    - PIA: Product Inactive/Discontinued
    - IST: Insufficient Stock
    - IQT: Invalid Quantity (COBOL: ADD 1 TO WS-INVALID-QUANTITY)
    - CLE: Credit Limit Exceeded (COBOL: ADD 1 TO WS-CREDIT-LIMIT-EXCEED)
    """
    try:
        logger.info("Determining final validation status")
        
        # Determine rejection code and reason based on validation flags
        # Priority order matches COBOL procedure execution order
        df_final = df_with_credit.withColumn(
            "rejection_code",
            when(~col("customer_found"), lit("CNF"))
            .when(~col("customer_active"), lit("IAC"))
            .when(~col("product_found"), lit("PNF"))
            .when(~col("product_active"), lit("PIA"))
            .when(~col("quantity_valid"), lit("IQT"))
            .when(~col("stock_sufficient"), lit("IST"))
            .when(~col("credit_ok"), lit("CLE"))
            .otherwise(lit(None))
        ).withColumn(
            "rejection_reason",
            when(~col("customer_found"), lit("CUSTOMER NOT FOUND IN MASTER FILE"))
            .when(~col("customer_active"), lit("CUSTOMER ACCOUNT IS INACTIVE OR SUSPENDED"))
            .when(~col("product_found"), lit("PRODUCT NOT FOUND IN CATALOG"))
            .when(~col("product_active"), lit("PRODUCT IS DISCONTINUED OR INACTIVE"))
            .when(~col("quantity_valid"), lit("INVALID QUANTITY - MUST BE GREATER THAN ZERO"))
            .when(~col("stock_sufficient"), lit("INSUFFICIENT STOCK AVAILABLE"))
            .when(~col("credit_ok"), lit("ORDER EXCEEDS CUSTOMER CREDIT LIMIT"))
            .otherwise(lit(None))
        )
        
        # Overall validation flag - Replicates COBOL: IF WS-EOF-ORDER-FLAG = 'N'
        df_final = df_final.withColumn(
            "is_valid",
            col("customer_found") & 
            col("customer_active") & 
            col("product_found") & 
            col("product_active") & 
            col("quantity_valid") & 
            col("stock_sufficient") & 
            col("credit_ok")
        )
        
        # Add processing date - Replicates: ACCEPT WS-CURRENT-DATE FROM DATE YYYYMMDD
        df_final = df_final.withColumn(
            "processing_date",
            lit(datetime.now().strftime("%Y%m%d"))
        )
        
        # Count validation results
        valid_count = df_final.filter(col("is_valid")).count()
        rejected_count = df_final.filter(~col("is_valid")).count()
        
        logger.info(f"Validation complete - Valid: {valid_count}, Rejected: {rejected_count}")
        
        return df_final
        
    except Exception as e:
        logger.error(f"Error determining final status: {str(e)}")
        raise


# ============================================================================
# OUTPUT WRITING FUNCTIONS
# ============================================================================

def write_outputs(processed_df, output_path):
    """
    Write validated and rejected orders to separate CSV files
    Replicates COBOL 3700-WRITE-VALIDATED-ORDER and 3800-WRITE-REJECTED-ORDER
    
    Splits processed DataFrame into:
    1. Validated orders (is_valid == True) -> validated_orders.csv
    2. Rejected orders (is_valid == False) -> rejected_orders.csv
    
    Output formats match COBOL FD file structures:
    - VALIDATED-ORDERS-FILE: order details with calculations
    - REJECTED-ORDERS-FILE: order ID, customer ID, rejection info
    """
    try:
        logger.info("Writing output files")
        
        # Split into validated and rejected
        validated_df = processed_df.filter(col("is_valid") == True)
        rejected_df = processed_df.filter(col("is_valid") == False)
        
        # Write validated orders - Replicates COBOL VALIDATED-ORDER-RECORD
        validated_output = validated_df.select(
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
            col("processing_date")
        )
        
        validated_output.coalesce(1).write.mode("overwrite") \
            .option("header", "true") \
            .csv(f"{output_path}/validated_orders")
        
        validated_count = validated_df.count()
        logger.info(f"Wrote {validated_count} validated orders to {output_path}/validated_orders")
        
        # Write rejected orders - Replicates COBOL REJECTED-ORDER-RECORD
        rejected_output = rejected_df.select(
            col("order_id"),
            col("customer_id"),
            col("rejection_code"),
            col("rejection_reason"),
            col("processing_date")
        )
        
        rejected_output.coalesce(1).write.mode("overwrite") \
            .option("header", "true") \
            .csv(f"{output_path}/rejected_orders")
        
        rejected_count = rejected_df.count()
        logger.info(f"Wrote {rejected_count} rejected orders to {output_path}/rejected_orders")
        
        return validated_df, rejected_df
        
    except Exception as e:
        logger.error(f"Error writing output files: {str(e)}")
        raise


def generate_summary_report(orders_df, validated_df, rejected_df, output_path):
    """
    Generate summary report with aggregations
    Replicates COBOL 4000-GENERATE-SUMMARY-REPORT
    
    Computes and formats:
    - Total orders processed (WS-ORDERS-READ)
    - Orders validated (WS-ORDERS-VALIDATED)
    - Orders rejected (WS-ORDERS-REJECTED)
    - Total order value (WS-TOTAL-ORDER-VALUE)
    - Total discounts (WS-TOTAL-DISCOUNT)
    - Total tax (WS-TOTAL-TAX)
    - Total profit (WS-TOTAL-PROFIT)
    - Rejection breakdown by code
    
    Maps to COBOL SUMMARY-REPORT-FILE and WS-REPORT-LINES
    """
    try:
        logger.info("Generating summary report")
        
        # Calculate aggregations - Replicates COBOL WS-COUNTERS and WS-ACCUMULATOR-FIELDS
        total_orders = orders_df.count()
        validated_count = validated_df.count()
        rejected_count = rejected_df.count()
        
        # Aggregate financial totals from validated orders only
        if validated_count > 0:
            financial_totals = validated_df.agg(
                spark_sum("total_amount").alias("total_order_value"),
                spark_sum("discount_amount").alias("total_discount"),
                spark_sum("tax_amount").alias("total_tax"),
                spark_sum("profit_margin").alias("total_profit")
            ).collect()[0]
            
            total_order_value = float(financial_totals["total_order_value"] or 0)
            total_discount = float(financial_totals["total_discount"] or 0)
            total_tax = float(financial_totals["total_tax"] or 0)
            total_profit = float(financial_totals["total_profit"] or 0)
        else:
            total_order_value = 0.0
            total_discount = 0.0
            total_tax = 0.0
            total_profit = 0.0
        
        # Get rejection breakdown
        if rejected_count > 0:
            rejection_breakdown = rejected_df.groupBy("rejection_code") \
                .count() \
                .orderBy("rejection_code") \
                .collect()
        else:
            rejection_breakdown = []
        
        # Format report - Replicates COBOL WS-REPORT-LINES formatting
        current_datetime = datetime.now()
        report_lines = []
        report_lines.append("=" * 80)
        report_lines.append("ORDER PROCESSING SUMMARY REPORT".center(80))
        report_lines.append("=" * 80)
        report_lines.append(f"DATE: {current_datetime.strftime('%Y%m%d')}".ljust(40) + 
                          f"TIME: {current_datetime.strftime('%H%M%S')}")
        report_lines.append("=" * 80)
        report_lines.append("")
        report_lines.append("ORDER PROCESSING STATISTICS:")
        report_lines.append("-" * 80)
        report_lines.append(f"TOTAL ORDERS PROCESSED:        {total_orders:>10,}")
        report_lines.append(f"ORDERS VALIDATED:              {validated_count:>10,}")
        report_lines.append(f"ORDERS REJECTED:               {rejected_count:>10,}")
        report_lines.append("")
        report_lines.append("FINANCIAL SUMMARY:")
        report_lines.append("-" * 80)
        report_lines.append(f"TOTAL ORDER VALUE:          ${total_order_value:>15,.2f}")
        report_lines.append(f"TOTAL DISCOUNTS:            ${total_discount:>15,.2f}")
        report_lines.append(f"TOTAL TAX:                  ${total_tax:>15,.2f}")
        report_lines.append(f"TOTAL PROFIT:               ${total_profit:>15,.2f}")
        report_lines.append("")
        
        if rejection_breakdown:
            report_lines.append("REJECTION BREAKDOWN:")
            report_lines.append("-" * 80)
            for row in rejection_breakdown:
                code = row["rejection_code"]
                count = row["count"]
                # Map codes to descriptions
                code_descriptions = {
                    "CNF": "Customer Not Found",
                    "IAC": "Inactive Customer",
                    "PNF": "Product Not Found",
                    "PIA": "Product Inactive",
                    "IST": "Insufficient Stock",
                    "IQT": "Invalid Quantity",
                    "CLE": "Credit Limit Exceeded"
                }
                description = code_descriptions.get(code, "Unknown")
                report_lines.append(f"{code} - {description:<40} {count:>10,}")
            report_lines.append("")
        
        report_lines.append("=" * 80)
        report_lines.append("END OF REPORT")
        report_lines.append("=" * 80)
        
        # Write report to file - Replicates COBOL WRITE SUMMARY-REPORT-RECORD
        report_path = f"{output_path}/summary_report.txt"
        with open(report_path, 'w') as f:
            f.write('\n'.join(report_lines))
        
        logger.info(f"Summary report written to {report_path}")
        
        # Also log key metrics
        logger.info(f"Summary: Total={total_orders}, Valid={validated_count}, Rejected={rejected_count}, "
                   f"Value=${total_order_value:,.2f}, Profit=${total_profit:,.2f}")
        
        return report_lines
        
    except Exception as e:
        logger.error(f"Error generating summary report: {str(e)}")
        raise


# ============================================================================
# MAIN ORCHESTRATION
# ============================================================================

def main():
    """
    Main ETL orchestration function
    Replicates COBOL 0000-MAIN-PROCESS procedure
    
    Pipeline stages:
    1. Initialization (1000-INITIALIZATION)
    2. Load pricing rules (2000-LOAD-PRICING-RULES)
    3. Process orders (3000-PROCESS-ORDERS loop)
    4. Generate summary report (4000-GENERATE-SUMMARY-REPORT)
    5. Termination (9000-TERMINATION)
    """
    import argparse
    
    # Parse command-line arguments
    parser = argparse.ArgumentParser(description='Order Processing ETL - COBOL to PySpark Migration')
    parser.add_argument('--input-path', required=True, help='Path to input data files')
    parser.add_argument('--output-path', required=True, help='Path for output files')
    parser.add_argument('--run-local', action='store_true', 
                       help='Run in local mode (default: YARN for EMR)')
    args = parser.parse_args()
    
    logger.info("=" * 80)
    logger.info("STARTING ORDER PROCESSING ETL")
    logger.info("=" * 80)
    logger.info(f"Input path: {args.input_path}")
    logger.info(f"Output path: {args.output_path}")
    logger.info(f"Run mode: {'LOCAL' if args.run_local else 'YARN (EMR)'}")
    
    try:
        # ====================================================================
        # 1000-INITIALIZATION - Create SparkSession
        # ====================================================================
        logger.info("Initializing Spark session")
        
        if args.run_local:
            spark = SparkSession.builder \
                .appName("Order_Processing_ETL") \
                .master("local[*]") \
                .config("spark.sql.adaptive.enabled", "true") \
                .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
                .getOrCreate()
        else:
            # EMR/YARN configuration
            spark = SparkSession.builder \
                .appName("Order_Processing_ETL") \
                .config("spark.sql.adaptive.enabled", "true") \
                .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
                .config("spark.sql.shuffle.partitions", "200") \
                .getOrCreate()
        
        spark.sparkContext.setLogLevel("WARN")
        logger.info("Spark session initialized successfully")
        
        # ====================================================================
        # 2000-LOAD-PRICING-RULES - Load all input files
        # ====================================================================
        logger.info("Loading input data files")
        
        customers_df = load_customers(spark, args.input_path)
        orders_df = load_orders(spark, args.input_path)
        products_df = load_products(spark, args.input_path)
        pricing_rules_df = load_pricing_rules(spark, args.input_path)
        
        logger.info("All input files loaded successfully")
        
        # ====================================================================
        # 3000-PROCESS-ORDERS - Execute ETL pipeline
        # ====================================================================
        logger.info("Starting ETL processing pipeline")
        
        # 3100-VALIDATE-ORDER - Validate and enrich
        enriched_df = validate_and_enrich_orders(orders_df, customers_df, products_df)
        
        # 3500-CALCULATE-ORDER-TOTALS - Apply pricing and calculate
        calculated_df = apply_pricing_rules_and_calculate(enriched_df, pricing_rules_df)
        
        # 3600-CHECK-CREDIT-LIMIT - Check credit limits
        credit_checked_df = check_credit_limit(calculated_df)
        
        # Determine final status and rejection reasons
        final_df = determine_final_status(credit_checked_df)
        
        logger.info("ETL processing pipeline completed")
        
        # ====================================================================
        # 3700/3800 - Write validated and rejected orders
        # ====================================================================
        validated_df, rejected_df = write_outputs(final_df, args.output_path)
        
        # ====================================================================
        # 4000-GENERATE-SUMMARY-REPORT
        # ====================================================================
        generate_summary_report(orders_df, validated_df, rejected_df, args.output_path)
        
        # ====================================================================
        # 9000-TERMINATION
        # ====================================================================
        logger.info("=" * 80)
        logger.info("ORDER PROCESSING ETL COMPLETED SUCCESSFULLY")
        logger.info("=" * 80)
        
        spark.stop()
        return 0
        
    except Exception as e:
        logger.error("=" * 80)
        logger.error("FATAL ERROR IN ETL PROCESSING")
        logger.error("=" * 80)
        logger.error(f"Error: {str(e)}", exc_info=True)
        
        try:
            spark.stop()
        except:
            pass
        
        return 1


if __name__ == "__main__":
    sys.exit(main())
