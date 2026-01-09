"""
PySpark Data Reader Module - SIMPLIFIED FOR DEMO
=================================================
Reads fixed-width COBOL flat files and converts to Spark DataFrames.

Input Files:
1. CUSTMAST.DAT - Customer Master (105 bytes/record)
2. ORDTRANS.DAT - Order Transactions (89 bytes/record)
3. PRODCAT.DAT - Product Catalog (119 bytes/record)
4. PRICERULE.DAT - Pricing Rules (42 bytes/record)

Author: Migration Team
Date: 2026-01-09
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, substring, trim
import os


# ==============================================================================
# CUSTOMER MASTER FILE READER - CUSTMAST.DAT (105 bytes/record)
# ==============================================================================
def read_customer_master(spark, file_path):
    """
    Read Customer Master file and convert to DataFrame.
    
    Supports both local filesystem paths and S3 URIs (s3a://bucket-name/path/to/CUSTMAST.DAT).
    
    COBOL PIC to Spark mapping:
    - CM-CUSTOMER-ID: PIC 9(10) → LongType
    - CM-CUSTOMER-NAME: PIC X(50) → StringType
    - CM-CUSTOMER-TYPE: PIC X(2) → StringType
    - CM-CREDIT-LIMIT: PIC 9(9)V99 → DecimalType(11,2)
    - CM-CURRENT-BALANCE: PIC 9(9)V99 → DecimalType(11,2)
    - CM-DISCOUNT-TIER: PIC 9(2) → IntegerType
    - CM-STATUS: PIC X(1) → StringType
    - CM-REGION-CODE: PIC X(3) → StringType
    - CM-LAST-ORDER-DATE: PIC 9(8) → IntegerType
    - CM-LOYALTY-POINTS: PIC 9(7) → IntegerType
    """
    raw_df = spark.read.text(file_path)
    
    df = raw_df.select(
        substring(col("value"), 1, 10).cast("long").alias("customer_id"),
        trim(substring(col("value"), 11, 50)).alias("customer_name"),
        substring(col("value"), 61, 2).alias("customer_type"),
        (substring(col("value"), 63, 11).cast("long") / 100.0).cast("decimal(11,2)").alias("credit_limit"),
        (substring(col("value"), 74, 11).cast("long") / 100.0).cast("decimal(11,2)").alias("current_balance"),
        substring(col("value"), 85, 2).cast("int").alias("discount_tier"),
        substring(col("value"), 87, 1).alias("status"),
        substring(col("value"), 88, 3).alias("region_code"),
        substring(col("value"), 91, 8).cast("int").alias("last_order_date"),
        substring(col("value"), 99, 7).cast("int").alias("loyalty_points")
    )
    
    return df


# ==============================================================================
# ORDER TRANSACTION FILE READER - ORDTRANS.DAT (89 bytes/record)
# ==============================================================================
def read_order_transactions(spark, file_path):
    """
    Read Order Transactions file and convert to DataFrame.
    
    Supports both local filesystem paths and S3 URIs (s3a://bucket-name/path/to/ORDTRANS.DAT).
    
    COBOL PIC to Spark mapping:
    - OT-ORDER-ID: PIC 9(12) → LongType
    - OT-CUSTOMER-ID: PIC 9(10) → LongType
    - OT-ORDER-DATE: PIC 9(8) → IntegerType
    - OT-ORDER-TIME: PIC 9(6) → IntegerType
    - OT-PRODUCT-ID: PIC X(15) → StringType
    - OT-QUANTITY: PIC 9(5) → IntegerType
    - OT-UNIT-PRICE: PIC 9(7)V99 → DecimalType(9,2)
    - OT-DISCOUNT-PCT: PIC 9(2)V99 → DecimalType(4,2)
    - OT-TAX-RATE: PIC 9(2)V99 → DecimalType(4,2)
    - OT-SHIPPING-METHOD: PIC X(2) → StringType
    - OT-PRIORITY-FLAG: PIC X(1) → StringType
    - OT-SALES-CHANNEL: PIC X(3) → StringType
    - OT-PROMO-CODE: PIC X(10) → StringType
    """
    raw_df = spark.read.text(file_path)
    
    df = raw_df.select(
        substring(col("value"), 1, 12).cast("long").alias("order_id"),
        substring(col("value"), 13, 10).cast("long").alias("customer_id"),
        substring(col("value"), 23, 8).cast("int").alias("order_date"),
        substring(col("value"), 31, 6).cast("int").alias("order_time"),
        trim(substring(col("value"), 37, 15)).alias("product_id"),
        substring(col("value"), 52, 5).cast("int").alias("quantity"),
        (substring(col("value"), 57, 9).cast("long") / 100.0).cast("decimal(9,2)").alias("unit_price"),
        (substring(col("value"), 66, 4).cast("int") / 100.0).cast("decimal(4,2)").alias("discount_pct"),
        (substring(col("value"), 70, 4).cast("int") / 100.0).cast("decimal(4,2)").alias("tax_rate"),
        substring(col("value"), 74, 2).alias("shipping_method"),
        substring(col("value"), 76, 1).alias("priority_flag"),
        substring(col("value"), 77, 3).alias("sales_channel"),
        trim(substring(col("value"), 80, 10)).alias("promo_code")
    )
    
    return df


# ==============================================================================
# PRODUCT CATALOG FILE READER - PRODCAT.DAT (119 bytes/record)
# ==============================================================================
def read_product_catalog(spark, file_path):
    """
    Read Product Catalog file and convert to DataFrame.
    
    Supports both local filesystem paths and S3 URIs (s3a://bucket-name/path/to/PRODCAT.DAT).
    
    COBOL PIC to Spark mapping:
    - PC-PRODUCT-ID: PIC X(15) → StringType
    - PC-PRODUCT-NAME: PIC X(60) → StringType
    - PC-CATEGORY-CODE: PIC X(5) → StringType
    - PC-BASE-PRICE: PIC 9(7)V99 → DecimalType(9,2)
    - PC-COST-PRICE: PIC 9(7)V99 → DecimalType(9,2)
    - PC-STOCK-QUANTITY: PIC 9(7) → IntegerType
    - PC-REORDER-LEVEL: PIC 9(5) → IntegerType
    - PC-WEIGHT: PIC 9(5)V99 → DecimalType(7,2)
    - PC-TAXABLE-FLAG: PIC X(1) → StringType
    - PC-STATUS: PIC X(1) → StringType
    """
    raw_df = spark.read.text(file_path)
    
    df = raw_df.select(
        trim(substring(col("value"), 1, 15)).alias("product_id"),
        trim(substring(col("value"), 16, 60)).alias("product_name"),
        trim(substring(col("value"), 76, 5)).alias("category_code"),
        (substring(col("value"), 81, 9).cast("long") / 100.0).cast("decimal(9,2)").alias("base_price"),
        (substring(col("value"), 90, 9).cast("long") / 100.0).cast("decimal(9,2)").alias("cost_price"),
        substring(col("value"), 99, 7).cast("int").alias("stock_quantity"),
        substring(col("value"), 106, 5).cast("int").alias("reorder_level"),
        (substring(col("value"), 111, 7).cast("long") / 100.0).cast("decimal(7,2)").alias("weight"),
        substring(col("value"), 118, 1).alias("taxable_flag"),
        substring(col("value"), 119, 1).alias("status")
    )
    
    return df


# ==============================================================================
# PRICING RULES FILE READER - PRICERULE.DAT (42 bytes/record)
# ==============================================================================
def read_pricing_rules(spark, file_path):
    """
    Read Pricing Rules file and convert to DataFrame.
    
    Supports both local filesystem paths and S3 URIs (s3a://bucket-name/path/to/PRICERULE.DAT).
    
    COBOL PIC to Spark mapping:
    - PR-RULE-ID: PIC 9(5) → IntegerType
    - PR-CUSTOMER-TYPE: PIC X(2) → StringType
    - PR-PRODUCT-CATEGORY: PIC X(5) → StringType
    - PR-MIN-QUANTITY: PIC 9(5) → IntegerType
    - PR-MAX-QUANTITY: PIC 9(5) → IntegerType
    - PR-DISCOUNT-PCT: PIC 9(2)V99 → DecimalType(4,2)
    - PR-EFFECTIVE-DATE: PIC 9(8) → IntegerType
    - PR-EXPIRY-DATE: PIC 9(8) → IntegerType
    """
    raw_df = spark.read.text(file_path)
    
    df = raw_df.select(
        substring(col("value"), 1, 5).cast("int").alias("rule_id"),
        substring(col("value"), 6, 2).alias("customer_type"),
        trim(substring(col("value"), 8, 5)).alias("product_category"),
        substring(col("value"), 13, 5).cast("int").alias("min_quantity"),
        substring(col("value"), 18, 5).cast("int").alias("max_quantity"),
        (substring(col("value"), 23, 4).cast("int") / 100.0).cast("decimal(4,2)").alias("discount_pct"),
        substring(col("value"), 27, 8).cast("int").alias("effective_date"),
        substring(col("value"), 35, 8).cast("int").alias("expiry_date")
    )
    
    return df


# ==============================================================================
# CONVENIENCE FUNCTION - Read All Input Files
# ==============================================================================
def read_all_input_files(spark, input_dir="."):
    """
    Read all input files and return a dictionary of DataFrames.
    
    Supports both local filesystem paths and S3 URIs:
    - Local: read_all_input_files(spark, "/local/path/to/data")
    - S3: read_all_input_files(spark, "s3a://my-bucket/input-data")
    
    Returns:
        Dictionary with keys: 'customers', 'orders', 'products', 'pricing_rules'
    """
    # Construct paths using S3-compatible format (forward slashes)
    # Use os.path.join for local paths, forward slash concatenation for S3 paths
    if input_dir.startswith("s3://") or input_dir.startswith("s3a://") or input_dir.startswith("s3n://"):
        # S3 path construction - use forward slashes
        base_path = input_dir.rstrip("/")
        customer_path = f"{base_path}/CUSTMAST.DAT"
        order_path = f"{base_path}/ORDTRANS.DAT"
        product_path = f"{base_path}/PRODCAT.DAT"
        pricing_path = f"{base_path}/PRICERULE.DAT"
    else:
        # Local filesystem path construction - use os.path.join
        customer_path = os.path.join(input_dir, "CUSTMAST.DAT")
        order_path = os.path.join(input_dir, "ORDTRANS.DAT")
        product_path = os.path.join(input_dir, "PRODCAT.DAT")
        pricing_path = os.path.join(input_dir, "PRICERULE.DAT")
    
    customers = read_customer_master(spark, customer_path)
    orders = read_order_transactions(spark, order_path)
    products = read_product_catalog(spark, product_path)
    pricing_rules = read_pricing_rules(spark, pricing_path)
    
    return {
        'customers': customers,
        'orders': orders,
        'products': products,
        'pricing_rules': pricing_rules
    }

