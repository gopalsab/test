# AWS FIS DynamoDB MRSC Replication Pause POC

Test how DynamoDB Global Tables with Multi-Region Strong Consistency (MRSC) behave when AWS Fault Injection Service (FIS) pauses replication.

📄 **See [TEST_RESULTS.md](TEST_RESULTS.md) for detailed findings**

## Prerequisites

- AWS CLI configured
- Python 3.8+
- Permissions for DynamoDB, FIS, and IAM
- Three AWS regions (e.g., us-east-1, us-east-2, us-west-2)

## Quick Start

### 1. Install Dependencies

```bash
pip install -r requirements.txt
```

### 2. Configure

Edit `config.yaml` with your preferred regions:

```yaml
aws:
  primary_region: us-east-1
  secondary_region: us-east-2
  witness_region: us-west-2
  
dynamodb:
  table_name: fis-mrsc-test-table
  enable_mrsc: true
  
fis:
  duration_minutes: 5
```

### 3. Setup MRSC Table

```bash
python setup_mrsc_global_table.py
```

Creates a global table with strong consistency across 3 regions.

### 4. Create FIS Experiment

```bash
python create_fis_experiment.py
```

Creates the FIS experiment template and configures IAM permissions.

### 5. Run Experiment

```bash
python run_fis_experiment.py
```

Starts the 5-minute replication pause experiment.

### 6. Test During Active Experiment

**In another terminal, immediately run:**

```bash
python test_during_fis.py
```

⚠️ **Important:** Must run while experiment is active, not after.

### 7. Cleanup

```bash
python cleanup.py
```

## What Gets Tested

The `test_during_fis.py` script tests:
- Write operations to primary region
- Read operations from secondary region
- Error rates and latency
- Recovery behavior

## Files

```
setup_mrsc_global_table.py     # Create MRSC table
create_fis_experiment.py       # Create FIS template
run_fis_experiment.py          # Run experiment
test_during_fis.py             # Test during pause
cleanup.py                     # Remove resources
config.yaml                    # Settings
TEST_RESULTS.md                # Detailed findings
```

## MRSC Requirements

- Exactly 3 AWS regions (2 replicas + 1 witness)
- Supported regions: us-east-1, us-east-2, us-west-2, ap-northeast-1, ap-northeast-2, ap-northeast-3, eu-west-1, eu-west-2, eu-central-1
- Table must be empty when enabling MRSC

## Important Notes

- **Test timing matters**: Run tests during active experiment, not after
- **FIS policies expire**: Resource policies are time-bound to experiment duration
- **Test in non-production**: Always test in non-production environments first
- **Monitor costs**: Cross-region data transfer charges apply

## Troubleshooting

**Experiment fails with "DependentServiceFailure"**
- Check IAM role has `dynamodb:InjectError` permission
- Verify table has `DisruptDynamoDb=Allowed` tag

**Writes succeed during FIS**
- Experiment may have already completed
- Verify experiment status is "running" before testing

**Cannot create MRSC table**
- Use supported regions only
- Ensure table is empty before enabling MRSC

## Documentation

- [TEST_RESULTS.md](TEST_RESULTS.md) - Test findings
- [AWS FIS Documentation](https://docs.aws.amazon.com/fis/latest/userguide/cross-region-scenario.html)
- [DynamoDB MRSC Documentation](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/V2globaltables_HowItWorks.html)
