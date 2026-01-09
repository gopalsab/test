"""
PySpark Schema Definitions - SIMPLIFIED FOR DEMO
=================================================
Defines schemas for COBOL data structures.

COBOL PIC to PySpark Mapping:
- PIC 9(n) → LongType/IntegerType
- PIC 9V9 → DecimalType
- PIC X → StringType

Author: Migration Team
Date: 2026-01-09
"""

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType, DecimalType

# Customer Master Schema - CUSTMAST.DAT (105 bytes/record)
customer_master_schema = StructType([
    StructField("customer_id", LongType(), False),          # PIC 9(10)
    StructField("customer_name", StringType(), False),      # PIC X(50)
    StructField("customer_type", StringType(), False),      # PIC X(2)
    StructField("credit_limit", DecimalType(11,2), False),  # PIC 9(9)V99
    StructField("current_balance", DecimalType(11,2), False), # PIC 9(9)V99
    StructField("discount_tier", IntegerType(), False),     # PIC 9(2)
    StructField("status", StringType(), False),             # PIC X(1)
    StructField("region_code", StringType(), False),        # PIC X(3)
    StructField("last_order_date", IntegerType(), False),   # PIC 9(8)
    StructField("loyalty_points", IntegerType(), False)     # PIC 9(7)
])

# Order Transaction Schema - ORDTRANS.DAT (89 bytes/record)
order_transaction_schema = StructType([
    StructField("order_id", LongType(), False),             # PIC 9(12)
    StructField("customer_id", LongType(), False),          # PIC 9(10)
    StructField("order_date", IntegerType(), False),        # PIC 9(8)
    StructField("order_time", IntegerType(), False),        # PIC 9(6)
    StructField("product_id", StringType(), False),         # PIC X(15)
    StructField("quantity", IntegerType(), False),          # PIC 9(5)
    StructField("unit_price", DecimalType(9,2), False),     # PIC 9(7)V99
    StructField("discount_pct", DecimalType(4,2), False),   # PIC 9(2)V99
    StructField("tax_rate", DecimalType(4,2), False),       # PIC 9(2)V99
    StructField("shipping_method", StringType(), False),    # PIC X(2)
    StructField("priority_flag", StringType(), False),      # PIC X(1)
    StructField("sales_channel", StringType(), False),      # PIC X(3)
    StructField("promo_code", StringType(), False)          # PIC X(10)
])

# Product Catalog Schema - PRODCAT.DAT (119 bytes/record)
product_catalog_schema = StructType([
    StructField("product_id", StringType(), False),         # PIC X(15)
    StructField("product_name", StringType(), False),       # PIC X(60)
    StructField("category_code", StringType(), False),      # PIC X(5)
    StructField("base_price", DecimalType(9,2), False),     # PIC 9(7)V99
    StructField("cost_price", DecimalType(9,2), False),     # PIC 9(7)V99
    StructField("stock_quantity", IntegerType(), False),    # PIC 9(7)
    StructField("reorder_level", IntegerType(), False),     # PIC 9(5)
    StructField("weight", DecimalType(7,2), False),         # PIC 9(5)V99
    StructField("taxable_flag", StringType(), False),       # PIC X(1)
    StructField("status", StringType(), False)              # PIC X(1)
])

# Pricing Rules Schema - PRICERULE.DAT (42 bytes/record)
pricing_rules_schema = StructType([
    StructField("rule_id", IntegerType(), False),           # PIC 9(5)
    StructField("customer_type", StringType(), False),      # PIC X(2)
    StructField("product_category", StringType(), False),   # PIC X(5)
    StructField("min_quantity", IntegerType(), False),      # PIC 9(5)
    StructField("max_quantity", IntegerType(), False),      # PIC 9(5)
    StructField("discount_pct", DecimalType(4,2), False),   # PIC 9(2)V99
    StructField("effective_date", IntegerType(), False),    # PIC 9(8)
    StructField("expiry_date", IntegerType(), False)        # PIC 9(8)
])

# Validated Order Schema (Output)
validated_order_schema = StructType([
    StructField("order_id", LongType(), False),
    StructField("customer_id", LongType(), False),
    StructField("customer_name", StringType(), False),
    StructField("product_id", StringType(), False),
    StructField("product_name", StringType(), False),
    StructField("quantity", IntegerType(), False),
    StructField("unit_price", DecimalType(9,2), False),
    StructField("subtotal", DecimalType(11,2), False),
    StructField("discount_amount", DecimalType(9,2), False),
    StructField("tax_amount", DecimalType(9,2), False),
    StructField("total_amount", DecimalType(11,2), False),
    StructField("profit_margin", DecimalType(7,2), False),
    StructField("processing_date", IntegerType(), False)
])

# Rejected Order Schema (Output)
rejected_order_schema = StructType([
    StructField("order_id", LongType(), False),
    StructField("customer_id", LongType(), False),
    StructField("rejection_code", StringType(), False),
    StructField("rejection_reason", StringType(), False),
    StructField("processing_date", IntegerType(), False)
])
