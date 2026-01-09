#!/usr/bin/env python3
"""
Simple validation script for COBOL to PySpark migration.
Checks syntax of all Python modules.
"""

import ast
import sys

modules = [
    'order_processing_etl.py',
    'data_readers.py',
    'business_logic.py',
    'data_writers.py',
    'schemas.py'
]

print("=" * 60)
print("COBOL to PySpark Migration - Syntax Validation")
print("=" * 60)
print()

all_passed = True

for module in modules:
    try:
        with open(module, 'r') as f:
            ast.parse(f.read())
        print(f"✓ {module:30s} PASS")
    except SyntaxError as e:
        print(f"✗ {module:30s} FAIL: {e}")
        all_passed = False
    except FileNotFoundError:
        print(f"✗ {module:30s} FAIL: File not found")
        all_passed = False

print()
print("=" * 60)
if all_passed:
    print("✓ ALL MODULES PASSED SYNTAX VALIDATION")
    print("=" * 60)
    sys.exit(0)
else:
    print("✗ SOME MODULES FAILED VALIDATION")
    print("=" * 60)
    sys.exit(1)
