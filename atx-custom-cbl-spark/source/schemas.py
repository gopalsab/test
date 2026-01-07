"""
PySpark Schema Definitions for COBOL ETL Migration
Converted from COBOL A06ET01 Data Structures

This module contains all schema definitions mapping COBOL PIC clauses
to appropriate PySpark data types for the Customer Order Processing System.
"""

from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, 
    LongType, DecimalType, DateType
)


# ============================================================================
# INPUT FILE SCHEMAS
# ============================================================================

# CUSTOMER-MASTER-RECORD Schema
# Maps to FD CUSTOMER-MASTER-FILE in COBOL
customer_master_schema = StructType([
    StructField("customer_id", LongType(), False),          # PIC 9(10) - 10 digit numeric
    StructField("customer_name", StringType(), True),       # PIC X(50) - 50 char alphanumeric
    StructField("customer_type", StringType(), True),       # PIC X(2) - 2 char code (RT/WS/EN)
    StructField("credit_limit", DecimalType(11, 2), True),  # PIC 9(9)V99 - 9 digits, 2 decimals
    StructField("current_balance", DecimalType(11, 2), True), # PIC 9(9)V99
    StructField("discount_tier", IntegerType(), True),      # PIC 9(2) - 2 digit numeric
    StructField("status", StringType(), True),              # PIC X(1) - status flag (A/S/C)
    StructField("region_code", StringType(), True),         # PIC X(3) - 3 char region
    StructField("last_order_date", IntegerType(), True),    # PIC 9(8) - YYYYMMDD format
    StructField("loyalty_points", IntegerType(), True)      # PIC 9(7) - 7 digit numeric
])

# ORDER-TRANSACTION-RECORD Schema
# Maps to FD ORDER-TRANS-FILE in COBOL
order_transaction_schema = StructType([
    StructField("order_id", LongType(), False),             # PIC 9(12) - 12 digit numeric
    StructField("customer_id", LongType(), False),          # PIC 9(10)
    StructField("order_date", IntegerType(), True),         # PIC 9(8) - YYYYMMDD
    StructField("order_time", IntegerType(), True),         # PIC 9(6) - HHMMSS
    StructField("product_id", StringType(), False),         # PIC X(15) - 15 char product code
    StructField("quantity", IntegerType(), True),           # PIC 9(5) - 5 digit quantity
    StructField("unit_price", DecimalType(9, 2), True),     # PIC 9(7)V99 - 7 digits, 2 decimals
    StructField("discount_pct", DecimalType(4, 2), True),   # PIC 9(2)V99 - percentage
    StructField("tax_rate", DecimalType(4, 2), True),       # PIC 9(2)V99 - percentage
    StructField("shipping_method", StringType(), True),     # PIC X(2) - shipping code
    StructField("priority_flag", StringType(), True),       # PIC X(1) - priority indicator
    StructField("sales_channel", StringType(), True),       # PIC X(3) - sales channel code
    StructField("promo_code", StringType(), True)           # PIC X(10) - promotion code
])

# PRODUCT-CATALOG-RECORD Schema
# Maps to FD PRODUCT-CATALOG-FILE in COBOL
product_catalog_schema = StructType([
    StructField("product_id", StringType(), False),         # PIC X(15) - primary key
    StructField("product_name", StringType(), True),        # PIC X(60) - product name
    StructField("category_code", StringType(), True),       # PIC X(5) - category code
    StructField("base_price", DecimalType(9, 2), True),     # PIC 9(7)V99
    StructField("cost_price", DecimalType(9, 2), True),     # PIC 9(7)V99
    StructField("stock_quantity", IntegerType(), True),     # PIC 9(7) - inventory level
    StructField("reorder_level", IntegerType(), True),      # PIC 9(5) - reorder threshold
    StructField("weight", DecimalType(7, 2), True),         # PIC 9(5)V99 - weight in lbs/kg
    StructField("taxable_flag", StringType(), True),        # PIC X(1) - Y/N flag
    StructField("status", StringType(), True)               # PIC X(1) - A/D (Active/Discontinued)
])

# PRICING-RULES-RECORD Schema
# Maps to FD PRICING-RULES-FILE in COBOL
pricing_rules_schema = StructType([
    StructField("rule_id", IntegerType(), False),           # PIC 9(5) - rule identifier
    StructField("customer_type", StringType(), True),       # PIC X(2) - RT/WS/EN
    StructField("product_category", StringType(), True),    # PIC X(5) - category code
    StructField("min_quantity", IntegerType(), True),       # PIC 9(5) - minimum order qty
    StructField("max_quantity", IntegerType(), True),       # PIC 9(5) - maximum order qty
    StructField("discount_pct", DecimalType(4, 2), True),   # PIC 9(2)V99 - discount percentage
    StructField("effective_date", IntegerType(), True),     # PIC 9(8) - YYYYMMDD
    StructField("expiry_date", IntegerType(), True)         # PIC 9(8) - YYYYMMDD
])


# ============================================================================
# OUTPUT FILE SCHEMAS
# ============================================================================

# VALIDATED-ORDER-RECORD Schema
# Maps to FD VALIDATED-ORDERS-FILE in COBOL
validated_order_schema = StructType([
    StructField("order_id", LongType(), False),             # PIC 9(12)
    StructField("customer_id", LongType(), False),          # PIC 9(10)
    StructField("customer_name", StringType(), True),       # PIC X(50)
    StructField("product_id", StringType(), False),         # PIC X(15)
    StructField("product_name", StringType(), True),        # PIC X(60)
    StructField("quantity", IntegerType(), True),           # PIC 9(5)
    StructField("unit_price", DecimalType(9, 2), True),     # PIC 9(7)V99
    StructField("subtotal", DecimalType(11, 2), True),      # PIC 9(9)V99
    StructField("discount_amount", DecimalType(9, 2), True), # PIC 9(7)V99
    StructField("tax_amount", DecimalType(9, 2), True),     # PIC 9(7)V99
    StructField("total_amount", DecimalType(11, 2), True),  # PIC 9(9)V99
    StructField("profit_margin", DecimalType(7, 2), True),  # PIC 9(5)V99
    StructField("processing_date", IntegerType(), True)     # PIC 9(8) - YYYYMMDD
])

# REJECTED-ORDER-RECORD Schema
# Maps to FD REJECTED-ORDERS-FILE in COBOL
rejected_order_schema = StructType([
    StructField("order_id", LongType(), False),             # PIC 9(12)
    StructField("customer_id", LongType(), False),          # PIC 9(10)
    StructField("rejection_code", StringType(), True),      # PIC X(3) - CNF/PNF/IAC/PIA/IST/IQT/CLE
    StructField("rejection_reason", StringType(), True),    # PIC X(100)
    StructField("processing_date", IntegerType(), True)     # PIC 9(8) - YYYYMMDD
])

# SUMMARY-REPORT-RECORD Schema
# Maps to FD SUMMARY-REPORT-FILE in COBOL
# Note: COBOL defines this as PIC X(132) - a single line format
# We'll structure it as individual fields for better processing
summary_report_schema = StructType([
    StructField("report_date", IntegerType(), True),        # PIC 9(8) - YYYYMMDD
    StructField("report_time", IntegerType(), True),        # PIC 9(6) - HHMMSS
    StructField("orders_read", IntegerType(), True),        # PIC 9(7)
    StructField("orders_validated", IntegerType(), True),   # PIC 9(7)
    StructField("orders_rejected", IntegerType(), True),    # PIC 9(7)
    StructField("customer_not_found", IntegerType(), True), # PIC 9(5)
    StructField("product_not_found", IntegerType(), True),  # PIC 9(5)
    StructField("credit_limit_exceed", IntegerType(), True), # PIC 9(5)
    StructField("invalid_quantity", IntegerType(), True),   # PIC 9(5)
    StructField("inactive_customer", IntegerType(), True),  # PIC 9(5)
    StructField("total_order_value", DecimalType(13, 2), True), # PIC 9(11)V99
    StructField("total_discount", DecimalType(13, 2), True),    # PIC 9(11)V99
    StructField("total_tax", DecimalType(13, 2), True),         # PIC 9(11)V99
    StructField("total_profit", DecimalType(13, 2), True)       # PIC 9(11)V99
])

# AUDIT-LOG-RECORD Schema
# Maps to FD AUDIT-LOG-FILE in COBOL
# Note: COBOL defines this as PIC X(200) - a single line format
audit_log_schema = StructType([
    StructField("log_timestamp", StringType(), True),       # Combined date/time string
    StructField("event_type", StringType(), True),          # Event description
    StructField("record_count", IntegerType(), True),       # Records processed
    StructField("status", StringType(), True),              # SUCCESS/FAILURE
    StructField("message", StringType(), True)              # Detailed message
])


# ============================================================================
# FIXED-WIDTH FORMAT SPECIFICATIONS
# ============================================================================
# These specifications define byte positions for parsing fixed-width COBOL files

# Customer Master File - Fixed Width Positions
customer_master_positions = [
    ("customer_id", 0, 10),         # Start: 0, Length: 10
    ("customer_name", 10, 50),      # Start: 10, Length: 50
    ("customer_type", 60, 2),       # Start: 60, Length: 2
    ("credit_limit", 62, 11),       # Start: 62, Length: 11 (includes decimal)
    ("current_balance", 73, 11),    # Start: 73, Length: 11
    ("discount_tier", 84, 2),       # Start: 84, Length: 2
    ("status", 86, 1),              # Start: 86, Length: 1
    ("region_code", 87, 3),         # Start: 87, Length: 3
    ("last_order_date", 90, 8),     # Start: 90, Length: 8
    ("loyalty_points", 98, 7)       # Start: 98, Length: 7
]

# Order Transaction File - Fixed Width Positions
order_transaction_positions = [
    ("order_id", 0, 12),            # Start: 0, Length: 12
    ("customer_id", 12, 10),        # Start: 12, Length: 10
    ("order_date", 22, 8),          # Start: 22, Length: 8
    ("order_time", 30, 6),          # Start: 30, Length: 6
    ("product_id", 36, 15),         # Start: 36, Length: 15
    ("quantity", 51, 5),            # Start: 51, Length: 5
    ("unit_price", 56, 9),          # Start: 56, Length: 9
    ("discount_pct", 65, 4),        # Start: 65, Length: 4
    ("tax_rate", 69, 4),            # Start: 69, Length: 4
    ("shipping_method", 73, 2),     # Start: 73, Length: 2
    ("priority_flag", 75, 1),       # Start: 75, Length: 1
    ("sales_channel", 76, 3),       # Start: 76, Length: 3
    ("promo_code", 79, 10)          # Start: 79, Length: 10
]

# Product Catalog File - Fixed Width Positions
product_catalog_positions = [
    ("product_id", 0, 15),          # Start: 0, Length: 15
    ("product_name", 15, 60),       # Start: 15, Length: 60
    ("category_code", 75, 5),       # Start: 75, Length: 5
    ("base_price", 80, 9),          # Start: 80, Length: 9
    ("cost_price", 89, 9),          # Start: 89, Length: 9
    ("stock_quantity", 98, 7),      # Start: 98, Length: 7
    ("reorder_level", 105, 5),      # Start: 105, Length: 5
    ("weight", 110, 7),             # Start: 110, Length: 7
    ("taxable_flag", 117, 1),       # Start: 117, Length: 1
    ("status", 118, 1)              # Start: 118, Length: 1
]

# Pricing Rules File - Fixed Width Positions
pricing_rules_positions = [
    ("rule_id", 0, 5),              # Start: 0, Length: 5
    ("customer_type", 5, 2),        # Start: 5, Length: 2
    ("product_category", 7, 5),     # Start: 7, Length: 5
    ("min_quantity", 12, 5),        # Start: 12, Length: 5
    ("max_quantity", 17, 5),        # Start: 17, Length: 5
    ("discount_pct", 22, 4),        # Start: 22, Length: 4
    ("effective_date", 26, 8),      # Start: 26, Length: 8
    ("expiry_date", 34, 8)          # Start: 34, Length: 8
]


# ============================================================================
# COBOL LEVEL-88 CONDITION MAPPINGS
# ============================================================================
# These constants define the valid values for COBOL level-88 conditions

# Customer Type Mappings (CM-CUSTOMER-TYPE level-88 conditions)
CUSTOMER_TYPE_RETAIL = "RT"      # CM-RETAIL
CUSTOMER_TYPE_WHOLESALE = "WS"   # CM-WHOLESALE
CUSTOMER_TYPE_ENTERPRISE = "EN"  # CM-ENTERPRISE

# Customer Status Mappings (CM-STATUS level-88 conditions)
CUSTOMER_STATUS_ACTIVE = "A"     # CM-ACTIVE
CUSTOMER_STATUS_SUSPENDED = "S"  # CM-SUSPENDED
CUSTOMER_STATUS_CLOSED = "C"     # CM-CLOSED

# Product Status Mappings (PC-STATUS level-88 conditions)
PRODUCT_STATUS_ACTIVE = "A"      # PC-ACTIVE
PRODUCT_STATUS_DISCONTINUED = "D" # PC-DISCONTINUED

# Rejection Codes
REJECTION_CODE_CUSTOMER_NOT_FOUND = "CNF"
REJECTION_CODE_PRODUCT_NOT_FOUND = "PNF"
REJECTION_CODE_INACTIVE_CUSTOMER = "IAC"
REJECTION_CODE_PRODUCT_INACTIVE = "PIA"
REJECTION_CODE_INSUFFICIENT_STOCK = "IST"
REJECTION_CODE_INVALID_QUANTITY = "IQT"
REJECTION_CODE_CREDIT_LIMIT_EXCEED = "CLE"


# ============================================================================
# HELPER FUNCTIONS FOR SCHEMA VALIDATION
# ============================================================================

def validate_customer_type(customer_type):
    """Validate customer type against COBOL level-88 conditions"""
    valid_types = [CUSTOMER_TYPE_RETAIL, CUSTOMER_TYPE_WHOLESALE, CUSTOMER_TYPE_ENTERPRISE]
    return customer_type in valid_types

def validate_customer_status(status):
    """Validate customer status against COBOL level-88 conditions"""
    valid_statuses = [CUSTOMER_STATUS_ACTIVE, CUSTOMER_STATUS_SUSPENDED, CUSTOMER_STATUS_CLOSED]
    return status in valid_statuses

def validate_product_status(status):
    """Validate product status against COBOL level-88 conditions"""
    valid_statuses = [PRODUCT_STATUS_ACTIVE, PRODUCT_STATUS_DISCONTINUED]
    return status in valid_statuses

def is_customer_active(status):
    """Check if customer is active (equivalent to COBOL CM-ACTIVE condition)"""
    return status == CUSTOMER_STATUS_ACTIVE

def is_product_active(status):
    """Check if product is active (equivalent to COBOL PC-ACTIVE condition)"""
    return status == PRODUCT_STATUS_ACTIVE


if __name__ == "__main__":
    # Schema validation and testing
    print("=" * 80)
    print("COBOL to PySpark Schema Definitions")
    print("=" * 80)
    
    print("\n1. Customer Master Schema:")
    print(customer_master_schema.simpleString())
    
    print("\n2. Order Transaction Schema:")
    print(order_transaction_schema.simpleString())
    
    print("\n3. Product Catalog Schema:")
    print(product_catalog_schema.simpleString())
    
    print("\n4. Pricing Rules Schema:")
    print(pricing_rules_schema.simpleString())
    
    print("\n5. Validated Order Schema:")
    print(validated_order_schema.simpleString())
    
    print("\n6. Rejected Order Schema:")
    print(rejected_order_schema.simpleString())
    
    print("\n7. Summary Report Schema:")
    print(summary_report_schema.simpleString())
    
    print("\n8. Audit Log Schema:")
    print(audit_log_schema.simpleString())
    
    print("\n" + "=" * 80)
    print("Schema definitions loaded successfully!")
    print("=" * 80)
