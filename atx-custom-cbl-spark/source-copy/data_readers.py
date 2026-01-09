"""
PySpark Data Reader Module for COBOL ETL Migration
===================================================
This module implements functions to read fixed-width flat files and convert
them to Spark DataFrames using the schemas defined in schemas.py.

The COBOL program reads four input files:
1. CUSTMAST.DAT - Customer Master File (indexed, 105 bytes per record)
2. ORDTRANS.DAT - Order Transactions File (sequential, 89 bytes per record)
3. PRODCAT.DAT - Product Catalog File (indexed, 119 bytes per record)
4. PRICERULE.DAT - Pricing Rules File (sequential, 42 bytes per record)

Author: Migration Team
Date: 2026-01-09
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, substring, trim, lit
from schemas import (
    customer_master_schema,
    order_transaction_schema,
    product_catalog_schema,
    pricing_rules_schema
)
import os


# ==============================================================================
# CUSTOMER MASTER FILE READER
# ==============================================================================
# COBOL Record: CUSTOMER-MASTER-RECORD (105 bytes)
# Field positions based on COBOL PIC clauses:
#   CM-CUSTOMER-ID: 0-10 (10 digits)
#   CM-CUSTOMER-NAME: 10-60 (50 chars)
#   CM-CUSTOMER-TYPE: 60-62 (2 chars)
#   CM-CREDIT-LIMIT: 62-73 (11 digits with implied decimal xx.xx)
#   CM-CURRENT-BALANCE: 73-84 (11 digits with implied decimal xx.xx)
#   CM-DISCOUNT-TIER: 84-86 (2 digits)
#   CM-STATUS: 86-87 (1 char)
#   CM-REGION-CODE: 87-90 (3 chars)
#   CM-LAST-ORDER-DATE: 90-98 (8 digits YYYYMMDD)
#   CM-LOYALTY-POINTS: 98-105 (7 digits)
# ==============================================================================
def read_customer_master(spark: SparkSession, file_path: str) -> DataFrame:
    """
    Read CUSTMAST.DAT file and convert to DataFrame.
    
    Args:
        spark: SparkSession instance
        file_path: Path to CUSTMAST.DAT file
        
    Returns:
        DataFrame with customer master records
        
    Raises:
        FileNotFoundError: If the file does not exist
    """
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Customer master file not found: {file_path}")
    
    # Read as text file (fixed-width records)
    raw_df = spark.read.text(file_path)
    
    # Extract fields based on fixed positions and convert to appropriate types
    df = raw_df.select(
        # CM-CUSTOMER-ID: positions 0-10, PIC 9(10) → LongType
        substring(col("value"), 1, 10).cast("long").alias("customer_id"),
        
        # CM-CUSTOMER-NAME: positions 10-60, PIC X(50) → StringType
        trim(substring(col("value"), 11, 50)).alias("customer_name"),
        
        # CM-CUSTOMER-TYPE: positions 60-62, PIC X(2) → StringType
        substring(col("value"), 61, 2).alias("customer_type"),
        
        # CM-CREDIT-LIMIT: positions 62-73, PIC 9(9)V99 → DecimalType(11,2)
        # Divide by 100 to add implied decimal places
        (substring(col("value"), 63, 11).cast("long") / 100.0).cast("decimal(11,2)").alias("credit_limit"),
        
        # CM-CURRENT-BALANCE: positions 73-84, PIC 9(9)V99 → DecimalType(11,2)
        (substring(col("value"), 74, 11).cast("long") / 100.0).cast("decimal(11,2)").alias("current_balance"),
        
        # CM-DISCOUNT-TIER: positions 84-86, PIC 9(2) → IntegerType
        substring(col("value"), 85, 2).cast("int").alias("discount_tier"),
        
        # CM-STATUS: positions 86-87, PIC X(1) → StringType
        substring(col("value"), 87, 1).alias("status"),
        
        # CM-REGION-CODE: positions 87-90, PIC X(3) → StringType
        substring(col("value"), 88, 3).alias("region_code"),
        
        # CM-LAST-ORDER-DATE: positions 90-98, PIC 9(8) → IntegerType
        substring(col("value"), 91, 8).cast("int").alias("last_order_date"),
        
        # CM-LOYALTY-POINTS: positions 98-105, PIC 9(7) → IntegerType
        substring(col("value"), 99, 7).cast("int").alias("loyalty_points")
    )
    
    return df


# ==============================================================================
# ORDER TRANSACTION FILE READER
# ==============================================================================
# COBOL Record: ORDER-TRANSACTION-RECORD (89 bytes)
# Field positions based on COBOL PIC clauses:
#   OT-ORDER-ID: 0-12 (12 digits)
#   OT-CUSTOMER-ID: 12-22 (10 digits)
#   OT-ORDER-DATE: 22-30 (8 digits)
#   OT-ORDER-TIME: 30-36 (6 digits)
#   OT-PRODUCT-ID: 36-51 (15 chars)
#   OT-QUANTITY: 51-56 (5 digits)
#   OT-UNIT-PRICE: 56-65 (9 digits with implied decimal)
#   OT-DISCOUNT-PCT: 65-69 (4 digits with implied decimal)
#   OT-TAX-RATE: 69-73 (4 digits with implied decimal)
#   OT-SHIPPING-METHOD: 73-75 (2 chars)
#   OT-PRIORITY-FLAG: 75-76 (1 char)
#   OT-SALES-CHANNEL: 76-79 (3 chars)
#   OT-PROMO-CODE: 79-89 (10 chars)
# ==============================================================================
def read_order_transactions(spark: SparkSession, file_path: str) -> DataFrame:
    """
    Read ORDTRANS.DAT file and convert to DataFrame.
    
    Args:
        spark: SparkSession instance
        file_path: Path to ORDTRANS.DAT file
        
    Returns:
        DataFrame with order transaction records
        
    Raises:
        FileNotFoundError: If the file does not exist
    """
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Order transaction file not found: {file_path}")
    
    # Read as text file (fixed-width records)
    raw_df = spark.read.text(file_path)
    
    # Extract fields based on fixed positions and convert to appropriate types
    df = raw_df.select(
        # OT-ORDER-ID: positions 0-12, PIC 9(12) → LongType
        substring(col("value"), 1, 12).cast("long").alias("order_id"),
        
        # OT-CUSTOMER-ID: positions 12-22, PIC 9(10) → LongType
        substring(col("value"), 13, 10).cast("long").alias("customer_id"),
        
        # OT-ORDER-DATE: positions 22-30, PIC 9(8) → IntegerType
        substring(col("value"), 23, 8).cast("int").alias("order_date"),
        
        # OT-ORDER-TIME: positions 30-36, PIC 9(6) → IntegerType
        substring(col("value"), 31, 6).cast("int").alias("order_time"),
        
        # OT-PRODUCT-ID: positions 36-51, PIC X(15) → StringType
        trim(substring(col("value"), 37, 15)).alias("product_id"),
        
        # OT-QUANTITY: positions 51-56, PIC 9(5) → IntegerType
        substring(col("value"), 52, 5).cast("int").alias("quantity"),
        
        # OT-UNIT-PRICE: positions 56-65, PIC 9(7)V99 → DecimalType(9,2)
        (substring(col("value"), 57, 9).cast("long") / 100.0).cast("decimal(9,2)").alias("unit_price"),
        
        # OT-DISCOUNT-PCT: positions 65-69, PIC 9(2)V99 → DecimalType(4,2)
        (substring(col("value"), 66, 4).cast("int") / 100.0).cast("decimal(4,2)").alias("discount_pct"),
        
        # OT-TAX-RATE: positions 69-73, PIC 9(2)V99 → DecimalType(4,2)
        (substring(col("value"), 70, 4).cast("int") / 100.0).cast("decimal(4,2)").alias("tax_rate"),
        
        # OT-SHIPPING-METHOD: positions 73-75, PIC X(2) → StringType
        substring(col("value"), 74, 2).alias("shipping_method"),
        
        # OT-PRIORITY-FLAG: positions 75-76, PIC X(1) → StringType
        substring(col("value"), 76, 1).alias("priority_flag"),
        
        # OT-SALES-CHANNEL: positions 76-79, PIC X(3) → StringType
        substring(col("value"), 77, 3).alias("sales_channel"),
        
        # OT-PROMO-CODE: positions 79-89, PIC X(10) → StringType
        trim(substring(col("value"), 80, 10)).alias("promo_code")
    )
    
    return df


# ==============================================================================
# PRODUCT CATALOG FILE READER
# ==============================================================================
# COBOL Record: PRODUCT-CATALOG-RECORD (119 bytes)
# Field positions based on COBOL PIC clauses:
#   PC-PRODUCT-ID: 0-15 (15 chars)
#   PC-PRODUCT-NAME: 15-75 (60 chars)
#   PC-CATEGORY-CODE: 75-80 (5 chars)
#   PC-BASE-PRICE: 80-89 (9 digits with implied decimal)
#   PC-COST-PRICE: 89-98 (9 digits with implied decimal)
#   PC-STOCK-QUANTITY: 98-105 (7 digits)
#   PC-REORDER-LEVEL: 105-110 (5 digits)
#   PC-WEIGHT: 110-117 (7 digits with implied decimal)
#   PC-TAXABLE-FLAG: 117-118 (1 char)
#   PC-STATUS: 118-119 (1 char)
# ==============================================================================
def read_product_catalog(spark: SparkSession, file_path: str) -> DataFrame:
    """
    Read PRODCAT.DAT file and convert to DataFrame.
    
    Args:
        spark: SparkSession instance
        file_path: Path to PRODCAT.DAT file
        
    Returns:
        DataFrame with product catalog records
        
    Raises:
        FileNotFoundError: If the file does not exist
    """
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Product catalog file not found: {file_path}")
    
    # Read as text file (fixed-width records)
    raw_df = spark.read.text(file_path)
    
    # Extract fields based on fixed positions and convert to appropriate types
    df = raw_df.select(
        # PC-PRODUCT-ID: positions 0-15, PIC X(15) → StringType
        trim(substring(col("value"), 1, 15)).alias("product_id"),
        
        # PC-PRODUCT-NAME: positions 15-75, PIC X(60) → StringType
        trim(substring(col("value"), 16, 60)).alias("product_name"),
        
        # PC-CATEGORY-CODE: positions 75-80, PIC X(5) → StringType
        trim(substring(col("value"), 76, 5)).alias("category_code"),
        
        # PC-BASE-PRICE: positions 80-89, PIC 9(7)V99 → DecimalType(9,2)
        (substring(col("value"), 81, 9).cast("long") / 100.0).cast("decimal(9,2)").alias("base_price"),
        
        # PC-COST-PRICE: positions 89-98, PIC 9(7)V99 → DecimalType(9,2)
        (substring(col("value"), 90, 9).cast("long") / 100.0).cast("decimal(9,2)").alias("cost_price"),
        
        # PC-STOCK-QUANTITY: positions 98-105, PIC 9(7) → IntegerType
        substring(col("value"), 99, 7).cast("int").alias("stock_quantity"),
        
        # PC-REORDER-LEVEL: positions 105-110, PIC 9(5) → IntegerType
        substring(col("value"), 106, 5).cast("int").alias("reorder_level"),
        
        # PC-WEIGHT: positions 110-117, PIC 9(5)V99 → DecimalType(7,2)
        (substring(col("value"), 111, 7).cast("long") / 100.0).cast("decimal(7,2)").alias("weight"),
        
        # PC-TAXABLE-FLAG: positions 117-118, PIC X(1) → StringType
        substring(col("value"), 118, 1).alias("taxable_flag"),
        
        # PC-STATUS: positions 118-119, PIC X(1) → StringType
        substring(col("value"), 119, 1).alias("status")
    )
    
    return df


# ==============================================================================
# PRICING RULES FILE READER
# ==============================================================================
# COBOL Record: PRICING-RULES-RECORD (42 bytes)
# Field positions based on COBOL PIC clauses:
#   PR-RULE-ID: 0-5 (5 digits)
#   PR-CUSTOMER-TYPE: 5-7 (2 chars)
#   PR-PRODUCT-CATEGORY: 7-12 (5 chars)
#   PR-MIN-QUANTITY: 12-17 (5 digits)
#   PR-MAX-QUANTITY: 17-22 (5 digits)
#   PR-DISCOUNT-PCT: 22-26 (4 digits with implied decimal)
#   PR-EFFECTIVE-DATE: 26-34 (8 digits)
#   PR-EXPIRY-DATE: 34-42 (8 digits)
# ==============================================================================
def read_pricing_rules(spark: SparkSession, file_path: str) -> DataFrame:
    """
    Read PRICERULE.DAT file and convert to DataFrame.
    
    Args:
        spark: SparkSession instance
        file_path: Path to PRICERULE.DAT file
        
    Returns:
        DataFrame with pricing rules records
        
    Raises:
        FileNotFoundError: If the file does not exist
    """
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Pricing rules file not found: {file_path}")
    
    # Read as text file (fixed-width records)
    raw_df = spark.read.text(file_path)
    
    # Extract fields based on fixed positions and convert to appropriate types
    df = raw_df.select(
        # PR-RULE-ID: positions 0-5, PIC 9(5) → IntegerType
        substring(col("value"), 1, 5).cast("int").alias("rule_id"),
        
        # PR-CUSTOMER-TYPE: positions 5-7, PIC X(2) → StringType
        substring(col("value"), 6, 2).alias("customer_type"),
        
        # PR-PRODUCT-CATEGORY: positions 7-12, PIC X(5) → StringType
        trim(substring(col("value"), 8, 5)).alias("product_category"),
        
        # PR-MIN-QUANTITY: positions 12-17, PIC 9(5) → IntegerType
        substring(col("value"), 13, 5).cast("int").alias("min_quantity"),
        
        # PR-MAX-QUANTITY: positions 17-22, PIC 9(5) → IntegerType
        substring(col("value"), 18, 5).cast("int").alias("max_quantity"),
        
        # PR-DISCOUNT-PCT: positions 22-26, PIC 9(2)V99 → DecimalType(4,2)
        (substring(col("value"), 23, 4).cast("int") / 100.0).cast("decimal(4,2)").alias("discount_pct"),
        
        # PR-EFFECTIVE-DATE: positions 26-34, PIC 9(8) → IntegerType
        substring(col("value"), 27, 8).cast("int").alias("effective_date"),
        
        # PR-EXPIRY-DATE: positions 34-42, PIC 9(8) → IntegerType
        substring(col("value"), 35, 8).cast("int").alias("expiry_date")
    )
    
    return df


# ==============================================================================
# UTILITY FUNCTIONS
# ==============================================================================
def read_all_input_files(spark: SparkSession, input_dir: str = ".") -> dict:
    """
    Read all input files and return a dictionary of DataFrames.
    
    Args:
        spark: SparkSession instance
        input_dir: Directory containing the input files (default: current directory)
        
    Returns:
        Dictionary with keys: 'customers', 'orders', 'products', 'pricing_rules'
        
    Raises:
        FileNotFoundError: If any required file is missing
    """
    try:
        customers = read_customer_master(spark, os.path.join(input_dir, "CUSTMAST.DAT"))
        orders = read_order_transactions(spark, os.path.join(input_dir, "ORDTRANS.DAT"))
        products = read_product_catalog(spark, os.path.join(input_dir, "PRODCAT.DAT"))
        pricing_rules = read_pricing_rules(spark, os.path.join(input_dir, "PRICERULE.DAT"))
        
        return {
            'customers': customers,
            'orders': orders,
            'products': products,
            'pricing_rules': pricing_rules
        }
    except FileNotFoundError as e:
        raise FileNotFoundError(f"Error reading input files: {str(e)}")


# ==============================================================================
# MODULE EXPORTS
# ==============================================================================
__all__ = [
    'read_customer_master',
    'read_order_transactions',
    'read_product_catalog',
    'read_pricing_rules',
    'read_all_input_files'
]


# ==============================================================================
# TESTING AND VALIDATION
# ==============================================================================
if __name__ == "__main__":
    """
    Test the data readers with local Spark session.
    """
    from pyspark.sql import SparkSession
    
    spark = SparkSession.builder \
        .appName("DataReadersTest") \
        .master("local[*]") \
        .getOrCreate()
    
    print("=" * 80)
    print("Testing Data Readers Module")
    print("=" * 80)
    
    try:
        # Test reading all files
        data = read_all_input_files(spark, ".")
        
        print("\n✓ Customer Master Records:", data['customers'].count())
        data['customers'].show(5, truncate=False)
        
        print("\n✓ Order Transaction Records:", data['orders'].count())
        data['orders'].show(5, truncate=False)
        
        print("\n✓ Product Catalog Records:", data['products'].count())
        data['products'].show(5, truncate=False)
        
        print("\n✓ Pricing Rules Records:", data['pricing_rules'].count())
        data['pricing_rules'].show(5, truncate=False)
        
        print("\n" + "=" * 80)
        print("All data readers tested successfully!")
        print("=" * 80)
        
    except Exception as e:
        print(f"\n✗ Error: {str(e)}")
        raise
    finally:
        spark.stop()
