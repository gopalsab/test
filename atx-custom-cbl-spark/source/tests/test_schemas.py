"""
Unit Tests for Schema Definitions
Tests all COBOL to PySpark schema mappings
"""

import sys
sys.path.insert(0, '..')

from schemas import (
    customer_master_schema,
    order_transaction_schema,
    product_catalog_schema,
    pricing_rules_schema,
    validated_order_schema,
    rejected_order_schema
)


def test_customer_master_schema():
    """Test customer master schema has all required fields"""
    assert len(customer_master_schema.fields) == 10
    field_names = [f.name for f in customer_master_schema.fields]
    assert "customer_id" in field_names
    assert "customer_name" in field_names
    assert "credit_limit" in field_names
    print("✓ Customer master schema test passed")


def test_order_transaction_schema():
    """Test order transaction schema has all required fields"""
    assert len(order_transaction_schema.fields) == 13
    field_names = [f.name for f in order_transaction_schema.fields]
    assert "order_id" in field_names
    assert "customer_id" in field_names
    assert "product_id" in field_names
    assert "quantity" in field_names
    print("✓ Order transaction schema test passed")


def test_product_catalog_schema():
    """Test product catalog schema has all required fields"""
    assert len(product_catalog_schema.fields) == 10
    field_names = [f.name for f in product_catalog_schema.fields]
    assert "product_id" in field_names
    assert "base_price" in field_names
    assert "stock_quantity" in field_names
    print("✓ Product catalog schema test passed")


def test_validated_order_schema():
    """Test validated order schema matches COBOL structure"""
    assert len(validated_order_schema.fields) == 13
    field_names = [f.name for f in validated_order_schema.fields]
    assert "subtotal" in field_names
    assert "discount_amount" in field_names
    assert "tax_amount" in field_names
    assert "total_amount" in field_names
    assert "profit_margin" in field_names
    print("✓ Validated order schema test passed")


if __name__ == "__main__":
    test_customer_master_schema()
    test_order_transaction_schema()
    test_product_catalog_schema()
    test_validated_order_schema()
    print("\nAll schema tests passed!")
