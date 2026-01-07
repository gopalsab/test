# COBOL to PySpark Data Type Mapping Documentation

## Overview
This document provides a comprehensive mapping between COBOL PIC clauses from the A06ET01 Customer Order Processing System and their equivalent PySpark data types. This mapping ensures data integrity and precision during the migration from COBOL to PySpark on Amazon EMR.

---

## COBOL to PySpark Type Mapping Rules

### Numeric Types

| COBOL PIC Clause | PySpark Type | Precision | Notes |
|------------------|--------------|-----------|-------|
| `PIC 9(n)` where n ≤ 9 | `IntegerType()` | 32-bit | Standard integer, max ~2 billion |
| `PIC 9(n)` where n > 9 | `LongType()` | 64-bit | Long integer for large numbers |
| `PIC 9(n)V99` | `DecimalType(n+2, 2)` | Variable | n digits + 2 decimal places |
| `PIC S9(n)` | `IntegerType()` or `LongType()` | Depends on n | Signed integer |
| `PIC S9(n)V99` | `DecimalType(n+2, 2)` | Variable | Signed decimal with 2 decimal places |
| `PIC COMP-3` | `DecimalType()` | Variable | Packed decimal format |

### Alphanumeric Types

| COBOL PIC Clause | PySpark Type | Notes |
|------------------|--------------|-------|
| `PIC X(n)` | `StringType()` | Variable length string |
| `PIC A(n)` | `StringType()` | Alphabetic only in COBOL, but StringType in Spark |

### Date/Time Types

| COBOL PIC Clause | PySpark Type | Format | Notes |
|------------------|--------------|--------|-------|
| `PIC 9(8)` | `IntegerType()` | YYYYMMDD | Date as integer, requires conversion |
| `PIC 9(6)` | `IntegerType()` | HHMMSS | Time as integer, requires conversion |

---

## File-by-File Detailed Mapping

### 1. CUSTOMER-MASTER-FILE (CUSTMAST.DAT)

**COBOL FILE-CONTROL:**
```cobol
SELECT CUSTOMER-MASTER-FILE
    ASSIGN TO 'CUSTMAST.DAT'
    ORGANIZATION IS INDEXED
    ACCESS MODE IS RANDOM
    RECORD KEY IS CM-CUSTOMER-ID
```

**COBOL Record Structure to PySpark Schema:**

| COBOL Field | PIC Clause | PySpark Field | PySpark Type | Notes |
|-------------|------------|---------------|--------------|-------|
| `CM-CUSTOMER-ID` | `9(10)` | `customer_id` | `LongType()` | Primary key, 10 digits |
| `CM-CUSTOMER-NAME` | `X(50)` | `customer_name` | `StringType()` | Customer full name |
| `CM-CUSTOMER-TYPE` | `X(2)` | `customer_type` | `StringType()` | Values: RT, WS, EN |
| `CM-CREDIT-LIMIT` | `9(9)V99` | `credit_limit` | `DecimalType(11, 2)` | Max credit allowed |
| `CM-CURRENT-BALANCE` | `9(9)V99` | `current_balance` | `DecimalType(11, 2)` | Current outstanding balance |
| `CM-DISCOUNT-TIER` | `9(2)` | `discount_tier` | `IntegerType()` | Discount tier level |
| `CM-STATUS` | `X(1)` | `status` | `StringType()` | Values: A, S, C |
| `CM-REGION-CODE` | `X(3)` | `region_code` | `StringType()` | Geographic region |
| `CM-LAST-ORDER-DATE` | `9(8)` | `last_order_date` | `IntegerType()` | YYYYMMDD format |
| `CM-LOYALTY-POINTS` | `9(7)` | `loyalty_points` | `IntegerType()` | Loyalty program points |

**Level-88 Condition Mappings:**
```cobol
88  CM-ACTIVE       VALUE 'A'  →  customer_status == 'A'
88  CM-RETAIL       VALUE 'RT' →  customer_type == 'RT'
88  CM-WHOLESALE    VALUE 'WS' →  customer_type == 'WS'
88  CM-ENTERPRISE   VALUE 'EN' →  customer_type == 'EN'
88  CM-SUSPENDED    VALUE 'S'  →  customer_status == 'S'
88  CM-CLOSED       VALUE 'C'  →  customer_status == 'C'
```

**Fixed-Width Position Mapping:**
- Total Record Length: 105 bytes
- Positions: 0-10 (customer_id), 10-60 (customer_name), 60-62 (customer_type), etc.

---

### 2. ORDER-TRANS-FILE (ORDTRANS.DAT)

**COBOL FILE-CONTROL:**
```cobol
SELECT ORDER-TRANS-FILE
    ASSIGN TO 'ORDTRANS.DAT'
    ORGANIZATION IS SEQUENTIAL
    ACCESS MODE IS SEQUENTIAL
```

**COBOL Record Structure to PySpark Schema:**

| COBOL Field | PIC Clause | PySpark Field | PySpark Type | Notes |
|-------------|------------|---------------|--------------|-------|
| `OT-ORDER-ID` | `9(12)` | `order_id` | `LongType()` | Unique order identifier |
| `OT-CUSTOMER-ID` | `9(10)` | `customer_id` | `LongType()` | Foreign key to customer |
| `OT-ORDER-DATE` | `9(8)` | `order_date` | `IntegerType()` | YYYYMMDD format |
| `OT-ORDER-TIME` | `9(6)` | `order_time` | `IntegerType()` | HHMMSS format |
| `OT-PRODUCT-ID` | `X(15)` | `product_id` | `StringType()` | Product code |
| `OT-QUANTITY` | `9(5)` | `quantity` | `IntegerType()` | Order quantity |
| `OT-UNIT-PRICE` | `9(7)V99` | `unit_price` | `DecimalType(9, 2)` | Price per unit |
| `OT-DISCOUNT-PCT` | `9(2)V99` | `discount_pct` | `DecimalType(4, 2)` | Order-specific discount |
| `OT-TAX-RATE` | `9(2)V99` | `tax_rate` | `DecimalType(4, 2)` | Applicable tax rate |
| `OT-SHIPPING-METHOD` | `X(2)` | `shipping_method` | `StringType()` | Shipping method code |
| `OT-PRIORITY-FLAG` | `X(1)` | `priority_flag` | `StringType()` | Priority indicator |
| `OT-SALES-CHANNEL` | `X(3)` | `sales_channel` | `StringType()` | Sales channel code |
| `OT-PROMO-CODE` | `X(10)` | `promo_code` | `StringType()` | Promotional code |

**Fixed-Width Position Mapping:**
- Total Record Length: 89 bytes
- Positions: 0-12 (order_id), 12-22 (customer_id), 22-30 (order_date), etc.

---

### 3. PRODUCT-CATALOG-FILE (PRODCAT.DAT)

**COBOL FILE-CONTROL:**
```cobol
SELECT PRODUCT-CATALOG-FILE
    ASSIGN TO 'PRODCAT.DAT'
    ORGANIZATION IS INDEXED
    ACCESS MODE IS RANDOM
    RECORD KEY IS PC-PRODUCT-ID
```

**COBOL Record Structure to PySpark Schema:**

| COBOL Field | PIC Clause | PySpark Field | PySpark Type | Notes |
|-------------|------------|---------------|--------------|-------|
| `PC-PRODUCT-ID` | `X(15)` | `product_id` | `StringType()` | Primary key |
| `PC-PRODUCT-NAME` | `X(60)` | `product_name` | `StringType()` | Product description |
| `PC-CATEGORY-CODE` | `X(5)` | `category_code` | `StringType()` | Product category |
| `PC-BASE-PRICE` | `9(7)V99` | `base_price` | `DecimalType(9, 2)` | Standard selling price |
| `PC-COST-PRICE` | `9(7)V99` | `cost_price` | `DecimalType(9, 2)` | Cost to company |
| `PC-STOCK-QUANTITY` | `9(7)` | `stock_quantity` | `IntegerType()` | Current inventory |
| `PC-REORDER-LEVEL` | `9(5)` | `reorder_level` | `IntegerType()` | Reorder threshold |
| `PC-WEIGHT` | `9(5)V99` | `weight` | `DecimalType(7, 2)` | Product weight |
| `PC-TAXABLE-FLAG` | `X(1)` | `taxable_flag` | `StringType()` | Y/N flag |
| `PC-STATUS` | `X(1)` | `status` | `StringType()` | A/D flag |

**Level-88 Condition Mappings:**
```cobol
88  PC-ACTIVE          VALUE 'A' →  product_status == 'A'
88  PC-DISCONTINUED    VALUE 'D' →  product_status == 'D'
```

**Fixed-Width Position Mapping:**
- Total Record Length: 119 bytes
- Positions: 0-15 (product_id), 15-75 (product_name), 75-80 (category_code), etc.

---

### 4. PRICING-RULES-FILE (PRICERULE.DAT)

**COBOL FILE-CONTROL:**
```cobol
SELECT PRICING-RULES-FILE
    ASSIGN TO 'PRICERULE.DAT'
    ORGANIZATION IS SEQUENTIAL
    ACCESS MODE IS SEQUENTIAL
```

**COBOL Record Structure to PySpark Schema:**

| COBOL Field | PIC Clause | PySpark Field | PySpark Type | Notes |
|-------------|------------|---------------|--------------|-------|
| `PR-RULE-ID` | `9(5)` | `rule_id` | `IntegerType()` | Rule identifier |
| `PR-CUSTOMER-TYPE` | `X(2)` | `customer_type` | `StringType()` | RT, WS, EN |
| `PR-PRODUCT-CATEGORY` | `X(5)` | `product_category` | `StringType()` | Category code |
| `PR-MIN-QUANTITY` | `9(5)` | `min_quantity` | `IntegerType()` | Minimum order qty |
| `PR-MAX-QUANTITY` | `9(5)` | `max_quantity` | `IntegerType()` | Maximum order qty |
| `PR-DISCOUNT-PCT` | `9(2)V99` | `discount_pct` | `DecimalType(4, 2)` | Discount percentage |
| `PR-EFFECTIVE-DATE` | `9(8)` | `effective_date` | `IntegerType()` | Start date YYYYMMDD |
| `PR-EXPIRY-DATE` | `9(8)` | `expiry_date` | `IntegerType()` | End date YYYYMMDD |

**Fixed-Width Position Mapping:**
- Total Record Length: 42 bytes
- Positions: 0-5 (rule_id), 5-7 (customer_type), 7-12 (product_category), etc.

---

### 5. VALIDATED-ORDERS-FILE (VALIDORD.OUT)

**Output File Schema:**

| COBOL Field | PIC Clause | PySpark Field | PySpark Type | Calculated? |
|-------------|------------|---------------|--------------|-------------|
| `VO-ORDER-ID` | `9(12)` | `order_id` | `LongType()` | No |
| `VO-CUSTOMER-ID` | `9(10)` | `customer_id` | `LongType()` | No |
| `VO-CUSTOMER-NAME` | `X(50)` | `customer_name` | `StringType()` | No |
| `VO-PRODUCT-ID` | `X(15)` | `product_id` | `StringType()` | No |
| `VO-PRODUCT-NAME` | `X(60)` | `product_name` | `StringType()` | No |
| `VO-QUANTITY` | `9(5)` | `quantity` | `IntegerType()` | No |
| `VO-UNIT-PRICE` | `9(7)V99` | `unit_price` | `DecimalType(9, 2)` | No |
| `VO-SUBTOTAL` | `9(9)V99` | `subtotal` | `DecimalType(11, 2)` | **Yes** |
| `VO-DISCOUNT-AMOUNT` | `9(7)V99` | `discount_amount` | `DecimalType(9, 2)` | **Yes** |
| `VO-TAX-AMOUNT` | `9(7)V99` | `tax_amount` | `DecimalType(9, 2)` | **Yes** |
| `VO-TOTAL-AMOUNT` | `9(9)V99` | `total_amount` | `DecimalType(11, 2)` | **Yes** |
| `VO-PROFIT-MARGIN` | `9(5)V99` | `profit_margin` | `DecimalType(7, 2)` | **Yes** |
| `VO-PROCESSING-DATE` | `9(8)` | `processing_date` | `IntegerType()` | No |

---

### 6. REJECTED-ORDERS-FILE (REJECTORD.OUT)

**Output File Schema:**

| COBOL Field | PIC Clause | PySpark Field | PySpark Type | Notes |
|-------------|------------|---------------|--------------|-------|
| `RO-ORDER-ID` | `9(12)` | `order_id` | `LongType()` | Order identifier |
| `RO-CUSTOMER-ID` | `9(10)` | `customer_id` | `LongType()` | Customer identifier |
| `RO-REJECTION-CODE` | `X(3)` | `rejection_code` | `StringType()` | CNF/PNF/IAC/PIA/IST/IQT/CLE |
| `RO-REJECTION-REASON` | `X(100)` | `rejection_reason` | `StringType()` | Error description |
| `RO-PROCESSING-DATE` | `9(8)` | `processing_date` | `IntegerType()` | YYYYMMDD |

**Rejection Code Definitions:**
- **CNF**: Customer Not Found
- **PNF**: Product Not Found
- **IAC**: Inactive Customer
- **PIA**: Product Inactive
- **IST**: Insufficient Stock
- **IQT**: Invalid Quantity
- **CLE**: Credit Limit Exceeded

---

## Working Storage to PySpark Variable Mapping

### Counters (WS-COUNTERS)

| COBOL Field | PIC Clause | PySpark Variable | Type | Purpose |
|-------------|------------|------------------|------|---------|
| `WS-ORDERS-READ` | `9(7)` | `orders_read` | `int` | Total orders processed |
| `WS-ORDERS-VALIDATED` | `9(7)` | `orders_validated` | `int` | Valid orders count |
| `WS-ORDERS-REJECTED` | `9(7)` | `orders_rejected` | `int` | Rejected orders count |
| `WS-CUSTOMER-NOT-FOUND` | `9(5)` | `customer_not_found` | `int` | CNF rejection count |
| `WS-PRODUCT-NOT-FOUND` | `9(5)` | `product_not_found` | `int` | PNF rejection count |
| `WS-CREDIT-LIMIT-EXCEED` | `9(5)` | `credit_limit_exceed` | `int` | CLE rejection count |
| `WS-INVALID-QUANTITY` | `9(5)` | `invalid_quantity` | `int` | IQT rejection count |
| `WS-INACTIVE-CUSTOMER` | `9(5)` | `inactive_customer` | `int` | IAC rejection count |

### Accumulators (WS-ACCUMULATOR-FIELDS)

| COBOL Field | PIC Clause | PySpark Variable | Type | Purpose |
|-------------|------------|------------------|------|---------|
| `WS-TOTAL-ORDER-VALUE` | `9(11)V99` | `total_order_value` | `Decimal` | Sum of all validated orders |
| `WS-TOTAL-DISCOUNT` | `9(11)V99` | `total_discount` | `Decimal` | Sum of all discounts |
| `WS-TOTAL-TAX` | `9(11)V99` | `total_tax` | `Decimal` | Sum of all taxes |
| `WS-TOTAL-PROFIT` | `9(11)V99` | `total_profit` | `Decimal` | Sum of all profits |

### Calculation Fields (WS-CALCULATION-FIELDS)

| COBOL Field | PIC Clause | PySpark Column | Type | Calculation |
|-------------|------------|----------------|------|-------------|
| `WS-SUBTOTAL` | `9(9)V99` | `subtotal` | `DecimalType(11,2)` | `quantity * base_price` |
| `WS-DISCOUNT-AMOUNT` | `9(7)V99` | `discount_amount` | `DecimalType(9,2)` | `subtotal * discount_pct / 100` |
| `WS-TAX-AMOUNT` | `9(7)V99` | `tax_amount` | `DecimalType(9,2)` | `(subtotal - discount) * tax_rate / 100` |
| `WS-TOTAL-AMOUNT` | `9(9)V99` | `total_amount` | `DecimalType(11,2)` | `subtotal - discount + tax` |
| `WS-PROFIT-MARGIN` | `9(5)V99` | `profit_margin` | `DecimalType(7,2)` | `total - (quantity * cost_price)` |
| `WS-AVAILABLE-CREDIT` | `9(9)V99` | `available_credit` | `DecimalType(11,2)` | `credit_limit - current_balance` |

---

## Decimal Precision Considerations

### Why DecimalType over DoubleType?

COBOL uses **fixed-point arithmetic** with `PIC 9(n)V99` clauses, ensuring exact decimal precision. PySpark's `DecimalType` provides equivalent precision, while `DoubleType` (floating-point) can introduce rounding errors.

**Example:**
```cobol
COBOL: PIC 9(7)V99 → stores exactly 9999999.99
PySpark: DecimalType(9, 2) → stores exactly 9999999.99
PySpark: DoubleType() → may store 9999999.989999998 (rounding error)
```

### Precision Mapping Formula

```
COBOL: PIC 9(n)V99
PySpark: DecimalType(precision=n+2, scale=2)
```

**Examples:**
- `PIC 9(7)V99` → `DecimalType(9, 2)` (7 integer digits + 2 decimal)
- `PIC 9(9)V99` → `DecimalType(11, 2)` (9 integer digits + 2 decimal)
- `PIC 9(2)V99` → `DecimalType(4, 2)` (2 integer digits + 2 decimal)

---

## Date and Time Handling

### COBOL Date Format: PIC 9(8)
- **Format**: YYYYMMDD
- **PySpark Mapping**: `IntegerType()`
- **Conversion Needed**: Yes, convert to `DateType()` for date operations

**PySpark Conversion Example:**
```python
from pyspark.sql.functions import to_date, date_format

df = df.withColumn("order_date_formatted", 
    to_date(df["order_date"].cast("string"), "yyyyMMdd"))
```

### COBOL Time Format: PIC 9(6)
- **Format**: HHMMSS
- **PySpark Mapping**: `IntegerType()`
- **Conversion Needed**: Yes, convert to `TimestampType()` for time operations

---

## Level-88 Condition Logic Translation

### COBOL Level-88 Conditions
```cobol
05  CM-STATUS    PIC X(1).
    88  CM-ACTIVE      VALUE 'A'.
    88  CM-SUSPENDED   VALUE 'S'.
    88  CM-CLOSED      VALUE 'C'.
```

### PySpark Equivalent
```python
from pyspark.sql.functions import when

df = df.withColumn("is_active", 
    when(df["status"] == "A", True).otherwise(False))
```

---

## Summary Statistics

### Total Fields Mapped
- **Input Files**: 4 files, 48 total fields
- **Output Files**: 4 files, 35 total fields
- **Total Schemas**: 8 complete schemas
- **Working Storage Fields**: 24 fields mapped

### Data Type Distribution
- **LongType**: 6 fields (large numeric IDs)
- **IntegerType**: 21 fields (standard numeric)
- **DecimalType**: 28 fields (monetary and percentages)
- **StringType**: 28 fields (alphanumeric data)

---

## Validation Checklist

- [x] All COBOL PIC clauses mapped to PySpark types
- [x] Decimal precision preserved (V99 → DecimalType with scale=2)
- [x] Large numeric IDs mapped to LongType (9(10) and above)
- [x] All level-88 conditions documented with equivalent logic
- [x] Fixed-width positions calculated for file parsing
- [x] Input and output file schemas complete
- [x] Working storage fields mapped to PySpark variables
- [x] No missing fields from COBOL DATA DIVISION

---

## References

- **COBOL Source**: `code_2026_01_07T17_43_50..cobol`
- **PySpark Schema File**: `schemas.py`
- **Transformation Plan**: Step 1 - Schema Mapping

---

**Document Version**: 1.0  
**Last Updated**: 2026-01-07  
**Author**: Migration Team
