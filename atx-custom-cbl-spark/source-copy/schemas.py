"""
PySpark Schema Definitions for COBOL ETL Migration
===================================================
This module defines StructType schemas for all COBOL data structures
from the A06ET01 Customer Order Processing System.

COBOL PIC Clause to PySpark Data Type Mapping:
- PIC 9(n)         → LongType (for n > 9), IntegerType (for n <= 9)
- PIC 9(n)V99      → DecimalType(n+2, 2)
- PIC 9(n)V9(m)    → DecimalType(n+m, m)
- PIC X(n)         → StringType
- PIC X             → StringType

Author: Migration Team
Date: 2026-01-09
"""

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType,
    DecimalType
)


# ==============================================================================
# CUSTOMER MASTER RECORD SCHEMA
# ==============================================================================
# COBOL FD: CUSTOMER-MASTER-FILE
# Record Length: 10 + 50 + 2 + 11 + 11 + 2 + 1 + 3 + 8 + 7 = 105 bytes
# ==============================================================================
customer_master_schema = StructType([
    # CM-CUSTOMER-ID: PIC 9(10) → LongType
    StructField("customer_id", LongType(), nullable=False),
    
    # CM-CUSTOMER-NAME: PIC X(50) → StringType
    StructField("customer_name", StringType(), nullable=False),
    
    # CM-CUSTOMER-TYPE: PIC X(2) → StringType
    # Values: 'RT' (Retail), 'WS' (Wholesale), 'EN' (Enterprise)
    StructField("customer_type", StringType(), nullable=False),
    
    # CM-CREDIT-LIMIT: PIC 9(9)V99 → DecimalType(11, 2)
    StructField("credit_limit", DecimalType(11, 2), nullable=False),
    
    # CM-CURRENT-BALANCE: PIC 9(9)V99 → DecimalType(11, 2)
    StructField("current_balance", DecimalType(11, 2), nullable=False),
    
    # CM-DISCOUNT-TIER: PIC 9(2) → IntegerType
    StructField("discount_tier", IntegerType(), nullable=False),
    
    # CM-STATUS: PIC X(1) → StringType
    # Values: 'A' (Active), 'S' (Suspended), 'C' (Closed)
    StructField("status", StringType(), nullable=False),
    
    # CM-REGION-CODE: PIC X(3) → StringType
    StructField("region_code", StringType(), nullable=False),
    
    # CM-LAST-ORDER-DATE: PIC 9(8) → IntegerType (YYYYMMDD format)
    StructField("last_order_date", IntegerType(), nullable=False),
    
    # CM-LOYALTY-POINTS: PIC 9(7) → IntegerType
    StructField("loyalty_points", IntegerType(), nullable=False)
])


# ==============================================================================
# ORDER TRANSACTION RECORD SCHEMA
# ==============================================================================
# COBOL FD: ORDER-TRANS-FILE
# Record Length: 12 + 10 + 8 + 6 + 15 + 5 + 9 + 4 + 4 + 2 + 1 + 3 + 10 = 89 bytes
# ==============================================================================
order_transaction_schema = StructType([
    # OT-ORDER-ID: PIC 9(12) → LongType
    StructField("order_id", LongType(), nullable=False),
    
    # OT-CUSTOMER-ID: PIC 9(10) → LongType
    StructField("customer_id", LongType(), nullable=False),
    
    # OT-ORDER-DATE: PIC 9(8) → IntegerType (YYYYMMDD format)
    StructField("order_date", IntegerType(), nullable=False),
    
    # OT-ORDER-TIME: PIC 9(6) → IntegerType (HHMMSS format)
    StructField("order_time", IntegerType(), nullable=False),
    
    # OT-PRODUCT-ID: PIC X(15) → StringType
    StructField("product_id", StringType(), nullable=False),
    
    # OT-QUANTITY: PIC 9(5) → IntegerType
    StructField("quantity", IntegerType(), nullable=False),
    
    # OT-UNIT-PRICE: PIC 9(7)V99 → DecimalType(9, 2)
    StructField("unit_price", DecimalType(9, 2), nullable=False),
    
    # OT-DISCOUNT-PCT: PIC 9(2)V99 → DecimalType(4, 2)
    StructField("discount_pct", DecimalType(4, 2), nullable=False),
    
    # OT-TAX-RATE: PIC 9(2)V99 → DecimalType(4, 2)
    StructField("tax_rate", DecimalType(4, 2), nullable=False),
    
    # OT-SHIPPING-METHOD: PIC X(2) → StringType
    StructField("shipping_method", StringType(), nullable=False),
    
    # OT-PRIORITY-FLAG: PIC X(1) → StringType
    StructField("priority_flag", StringType(), nullable=False),
    
    # OT-SALES-CHANNEL: PIC X(3) → StringType
    StructField("sales_channel", StringType(), nullable=False),
    
    # OT-PROMO-CODE: PIC X(10) → StringType
    StructField("promo_code", StringType(), nullable=False)
])


# ==============================================================================
# PRODUCT CATALOG RECORD SCHEMA
# ==============================================================================
# COBOL FD: PRODUCT-CATALOG-FILE
# Record Length: 15 + 60 + 5 + 9 + 9 + 7 + 5 + 7 + 1 + 1 = 119 bytes
# ==============================================================================
product_catalog_schema = StructType([
    # PC-PRODUCT-ID: PIC X(15) → StringType
    StructField("product_id", StringType(), nullable=False),
    
    # PC-PRODUCT-NAME: PIC X(60) → StringType
    StructField("product_name", StringType(), nullable=False),
    
    # PC-CATEGORY-CODE: PIC X(5) → StringType
    StructField("category_code", StringType(), nullable=False),
    
    # PC-BASE-PRICE: PIC 9(7)V99 → DecimalType(9, 2)
    StructField("base_price", DecimalType(9, 2), nullable=False),
    
    # PC-COST-PRICE: PIC 9(7)V99 → DecimalType(9, 2)
    StructField("cost_price", DecimalType(9, 2), nullable=False),
    
    # PC-STOCK-QUANTITY: PIC 9(7) → IntegerType
    StructField("stock_quantity", IntegerType(), nullable=False),
    
    # PC-REORDER-LEVEL: PIC 9(5) → IntegerType
    StructField("reorder_level", IntegerType(), nullable=False),
    
    # PC-WEIGHT: PIC 9(5)V99 → DecimalType(7, 2)
    StructField("weight", DecimalType(7, 2), nullable=False),
    
    # PC-TAXABLE-FLAG: PIC X(1) → StringType
    # Values: 'Y' (Taxable), 'N' (Non-taxable)
    StructField("taxable_flag", StringType(), nullable=False),
    
    # PC-STATUS: PIC X(1) → StringType
    # Values: 'A' (Active), 'D' (Discontinued)
    StructField("status", StringType(), nullable=False)
])


# ==============================================================================
# PRICING RULES RECORD SCHEMA
# ==============================================================================
# COBOL FD: PRICING-RULES-FILE
# Record Length: 5 + 2 + 5 + 5 + 5 + 4 + 8 + 8 = 42 bytes
# ==============================================================================
pricing_rules_schema = StructType([
    # PR-RULE-ID: PIC 9(5) → IntegerType
    StructField("rule_id", IntegerType(), nullable=False),
    
    # PR-CUSTOMER-TYPE: PIC X(2) → StringType
    # Values: 'RT', 'WS', 'EN'
    StructField("customer_type", StringType(), nullable=False),
    
    # PR-PRODUCT-CATEGORY: PIC X(5) → StringType
    StructField("product_category", StringType(), nullable=False),
    
    # PR-MIN-QUANTITY: PIC 9(5) → IntegerType
    StructField("min_quantity", IntegerType(), nullable=False),
    
    # PR-MAX-QUANTITY: PIC 9(5) → IntegerType
    StructField("max_quantity", IntegerType(), nullable=False),
    
    # PR-DISCOUNT-PCT: PIC 9(2)V99 → DecimalType(4, 2)
    StructField("discount_pct", DecimalType(4, 2), nullable=False),
    
    # PR-EFFECTIVE-DATE: PIC 9(8) → IntegerType (YYYYMMDD format)
    StructField("effective_date", IntegerType(), nullable=False),
    
    # PR-EXPIRY-DATE: PIC 9(8) → IntegerType (YYYYMMDD format)
    StructField("expiry_date", IntegerType(), nullable=False)
])


# ==============================================================================
# VALIDATED ORDER RECORD SCHEMA (OUTPUT)
# ==============================================================================
# COBOL FD: VALIDATED-ORDERS-FILE
# Record Length: 12 + 10 + 50 + 15 + 60 + 5 + 9 + 11 + 9 + 9 + 11 + 7 + 8 = 216 bytes
# ==============================================================================
validated_order_schema = StructType([
    # VO-ORDER-ID: PIC 9(12) → LongType
    StructField("order_id", LongType(), nullable=False),
    
    # VO-CUSTOMER-ID: PIC 9(10) → LongType
    StructField("customer_id", LongType(), nullable=False),
    
    # VO-CUSTOMER-NAME: PIC X(50) → StringType
    StructField("customer_name", StringType(), nullable=False),
    
    # VO-PRODUCT-ID: PIC X(15) → StringType
    StructField("product_id", StringType(), nullable=False),
    
    # VO-PRODUCT-NAME: PIC X(60) → StringType
    StructField("product_name", StringType(), nullable=False),
    
    # VO-QUANTITY: PIC 9(5) → IntegerType
    StructField("quantity", IntegerType(), nullable=False),
    
    # VO-UNIT-PRICE: PIC 9(7)V99 → DecimalType(9, 2)
    StructField("unit_price", DecimalType(9, 2), nullable=False),
    
    # VO-SUBTOTAL: PIC 9(9)V99 → DecimalType(11, 2)
    StructField("subtotal", DecimalType(11, 2), nullable=False),
    
    # VO-DISCOUNT-AMOUNT: PIC 9(7)V99 → DecimalType(9, 2)
    StructField("discount_amount", DecimalType(9, 2), nullable=False),
    
    # VO-TAX-AMOUNT: PIC 9(7)V99 → DecimalType(9, 2)
    StructField("tax_amount", DecimalType(9, 2), nullable=False),
    
    # VO-TOTAL-AMOUNT: PIC 9(9)V99 → DecimalType(11, 2)
    StructField("total_amount", DecimalType(11, 2), nullable=False),
    
    # VO-PROFIT-MARGIN: PIC 9(5)V99 → DecimalType(7, 2)
    StructField("profit_margin", DecimalType(7, 2), nullable=False),
    
    # VO-PROCESSING-DATE: PIC 9(8) → IntegerType (YYYYMMDD format)
    StructField("processing_date", IntegerType(), nullable=False)
])


# ==============================================================================
# REJECTED ORDER RECORD SCHEMA (OUTPUT)
# ==============================================================================
# COBOL FD: REJECTED-ORDERS-FILE
# Record Length: 12 + 10 + 3 + 100 + 8 = 133 bytes
# ==============================================================================
rejected_order_schema = StructType([
    # RO-ORDER-ID: PIC 9(12) → LongType
    StructField("order_id", LongType(), nullable=False),
    
    # RO-CUSTOMER-ID: PIC 9(10) → LongType
    StructField("customer_id", LongType(), nullable=False),
    
    # RO-REJECTION-CODE: PIC X(3) → StringType
    # Values: 'CNF' (Customer Not Found), 'IAC' (Inactive Customer),
    #         'PNF' (Product Not Found), 'PIA' (Product Inactive),
    #         'IST' (Insufficient Stock), 'IQT' (Invalid Quantity),
    #         'CLE' (Credit Limit Exceeded)
    StructField("rejection_code", StringType(), nullable=False),
    
    # RO-REJECTION-REASON: PIC X(100) → StringType
    StructField("rejection_reason", StringType(), nullable=False),
    
    # RO-PROCESSING-DATE: PIC 9(8) → IntegerType (YYYYMMDD format)
    StructField("processing_date", IntegerType(), nullable=False)
])


# ==============================================================================
# SCHEMA EXPORT - Make all schemas available for import
# ==============================================================================
__all__ = [
    'customer_master_schema',
    'order_transaction_schema',
    'product_catalog_schema',
    'pricing_rules_schema',
    'validated_order_schema',
    'rejected_order_schema'
]


# ==============================================================================
# SCHEMA VALIDATION UTILITIES
# ==============================================================================
def print_schema_info():
    """
    Utility function to print schema information for validation and documentation.
    """
    print("=" * 80)
    print("COBOL to PySpark Schema Mappings")
    print("=" * 80)
    
    schemas = {
        "Customer Master": customer_master_schema,
        "Order Transaction": order_transaction_schema,
        "Product Catalog": product_catalog_schema,
        "Pricing Rules": pricing_rules_schema,
        "Validated Order": validated_order_schema,
        "Rejected Order": rejected_order_schema
    }
    
    for name, schema in schemas.items():
        print(f"\n{name} Schema ({len(schema.fields)} fields):")
        for field in schema.fields:
            nullable = "nullable" if field.nullable else "not null"
            print(f"  - {field.name}: {field.dataType} ({nullable})")
    
    print("\n" + "=" * 80)
    print("All schemas loaded successfully!")
    print("=" * 80)


if __name__ == "__main__":
    # When run directly, print schema information
    print_schema_info()
