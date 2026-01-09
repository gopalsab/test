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
