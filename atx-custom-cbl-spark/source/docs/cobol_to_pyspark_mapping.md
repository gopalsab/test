# COBOL to PySpark Mapping Reference

## Paragraph-to-Function Mapping

| COBOL Paragraph | PySpark Function | File |
|----------------|------------------|------|
| 0000-MAIN-PROCESS | main() | order_processing_etl.py |
| 1000-INITIALIZATION | SparkSession creation | order_processing_etl.py |
| 2000-LOAD-PRICING-RULES | read_pricing_rules() | order_processing_etl.py |
| 3000-PROCESS-ORDERS | main() orchestration | order_processing_etl.py |
| 3200-VALIDATE-CUSTOMER | validate_customer() | validation_rules.py |
| 3300-VALIDATE-PRODUCT | validate_product() | validation_rules.py |
| 3400-VALIDATE-QUANTITY | validate_quantity() | validation_rules.py |
| 3500-CALCULATE-ORDER-TOTALS | perform_calculation_pipeline() | calculations.py |
| 3510-APPLY-PRICING-RULES | apply_pricing_rules() | calculations.py |
| 3600-CHECK-CREDIT-LIMIT | check_credit_limit() | calculations.py |
| 3700-WRITE-VALIDATED-ORDER | write_validated_orders() | output_writers.py |
| 3800-WRITE-REJECTED-ORDER | write_rejected_orders() | output_writers.py |
| 4000-GENERATE-SUMMARY-REPORT | generate_summary_statistics() | aggregations.py |
| 9000-TERMINATION | finally block + write_audit_log() | order_processing_etl.py |

## COBOL Verb to PySpark Operation Mapping

| COBOL Verb | PySpark Operation | Example |
|-----------|-------------------|---------|
| READ | spark.read.text() + parsing | read_customer_master() |
| WRITE | df.write.parquet() | write_validated_orders() |
| COMPUTE | withColumn() | calculate_subtotal() |
| IF-THEN-ELSE | when().otherwise() | validate_customer() |
| PERFORM UNTIL | DataFrame operations | No explicit loop needed |
| ADD | F.sum() or + operator | Aggregations |
| MOVE | withColumn() or alias() | Column transformations |
| DISPLAY | logger.info() | Throughout |

## Data Structure Mapping

### Customer Master (CM)
- CM-CUSTOMER-ID → customer_id (LongType)
- CM-CUSTOMER-NAME → customer_name (StringType)
- CM-CREDIT-LIMIT → credit_limit (DecimalType(11,2))
- CM-ACTIVE → status == 'A' (Boolean expression)

### Order Transaction (OT)
- OT-ORDER-ID → order_id (LongType)
- OT-QUANTITY → quantity (IntegerType)
- OT-UNIT-PRICE → unit_price (DecimalType(9,2))

### Calculation Fields (WS)
- WS-SUBTOTAL → subtotal column
- WS-DISCOUNT-AMOUNT → discount_amount column
- WS-TAX-AMOUNT → tax_amount column
- WS-TOTAL-AMOUNT → total_amount column
- WS-PROFIT-MARGIN → profit_margin column

## Level-88 Conditions
```cobol
88  CM-ACTIVE   VALUE 'A'   →   F.col("status") == "A"
88  CM-RETAIL   VALUE 'RT'  →   F.col("customer_type") == "RT"
88  PC-ACTIVE   VALUE 'A'   →   F.col("status") == "A"
```

## File Access Patterns
- **COBOL INDEXED + RANDOM**: DataFrame + broadcast join
- **COBOL SEQUENTIAL**: spark.read with parsing
- **COBOL OCCURS TABLE**: DataFrame (no array needed)

## Complete Migration Reference
See `data_mapping.md` for detailed field-by-field mapping.
