# Test Suite for COBOL to PySpark Migration

## Overview
Comprehensive test suite validating the PySpark migration matches COBOL behavior.

## Test Files
- `test_schemas.py`: Schema definition validation
- `test_validations.py`: Validation logic tests (requires PySpark)
- `test_calculations.py`: Calculation logic tests (requires PySpark)
- `test_integration.py`: End-to-end integration tests (requires PySpark)

## Running Tests
Tests require PySpark installation:
```bash
pip install pyspark pytest

# Run all tests
pytest tests/

# Run specific test
python tests/test_schemas.py
```

## Test Data
Sample test data is provided in `test_data/` directory.
