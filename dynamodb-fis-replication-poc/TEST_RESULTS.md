# DynamoDB MRSC + FIS Test Results

## Test Date: February 11, 2026

## Summary

Successfully tested AWS FIS (Fault Injection Service) replication pause action on DynamoDB Global Table with MRSC (Multi-Region Strong Consistency).

**Key Finding:** FIS blocks MRSC write operations during active experiment, causing high failure rates and latency.

## Test Setup

- **Table**: `fis-mrsc-test-table`
- **Primary Region**: us-east-1 (N. Virginia)
- **Secondary Region**: us-east-2 (Ohio)
- **Witness Region**: us-west-2 (Oregon)
- **Consistency Mode**: STRONG (MRSC)
- **FIS Action**: `aws:dynamodb:global-table-pause-replication`
- **Duration**: 5 minutes

## Test Results

### During Active FIS Experiment (EXPwfKxEwK5pD8T6xS)

**Write Operations to Primary (us-east-1):**

Test: 5 consecutive write attempts
```
Write 1: FAILED - InternalServerError (max retries: 9)
Write 2: FAILED - InternalServerError (max retries: 9)
Write 3: FAILED - InternalServerError (max retries: 9)
Write 4: FAILED - InternalServerError (max retries: 9)
Write 5: SUCCESS (1027.37ms)
```

**Results:**
- ❌ **80% failure rate** (4 out of 5 failed)
- ⚠️ **10-15x higher latency** for successful writes (1027ms vs normal 60-70ms)
- **Error**: `InternalServerError: reached max retries: 9`

**Read Operations from Secondary (us-east-2):**
- ✅ Reads continued working
- ✅ Could access existing data
- ⚠️ Could not verify new data replication (writes were failing)

### After FIS Experiment Completed

**Write Operations:**

Test: 5 consecutive write attempts
```
Write 1: SUCCESS (3657.40ms) ← Recovery phase
Write 2: SUCCESS (66.32ms)   ← Normal
Write 3: SUCCESS (1890.88ms) ← Still recovering
Write 4: SUCCESS (1875.82ms) ← Still recovering
Write 5: SUCCESS (70.84ms)   ← Normal
```

**Results:**
- ✅ **100% success rate**
- ⚠️ **Elevated latency during recovery** (1800-3600ms for first few writes)
- ✅ **Latency normalized** to 60-70ms after recovery

## Key Insights

### 1. FIS Blocks MRSC Operations

FIS successfully disrupts MRSC synchronous coordination:
- Blocks DynamoDB replication service role
- Prevents cross-region write coordination
- Causes write operations to fail

### 2. Impact on Write Operations

During FIS pause:
- Most writes fail with InternalServerError
- Successful writes experience severe latency degradation
- Strong consistency cannot be maintained

### 3. Impact on Read Operations

During FIS pause:
- Reads from secondary region continue working
- Can access existing data
- Cannot verify if new writes would replicate (since writes fail)

### 4. Recovery Behavior

After FIS experiment ends:
- Writes resume immediately
- Initial elevated latency (likely replication catch-up)
- Latency normalizes within a few operations

## Comparison: MREC vs MRSC

### MREC (Eventual Consistency)
- **Writes**: ✅ Continue normally
- **Reads**: ⚠️ Serve stale data
- **Impact**: Secondary regions fall behind

### MRSC (Strong Consistency)
- **Writes**: ❌ 80% fail, 20% succeed with high latency
- **Reads**: ✅ Continue (existing data)
- **Impact**: Write operations severely degraded

## Application Implications

### What Applications Must Handle

1. **Write Failures**
   - Handle `InternalServerError` gracefully
   - Implement retry logic with exponential backoff
   - Use circuit breaker patterns

2. **Elevated Latency**
   - Expect 10-15x latency during disruptions
   - Set appropriate timeouts
   - Monitor latency percentiles

3. **Recovery Period**
   - Expect elevated latency post-recovery
   - Implement health checks
   - Gradual traffic ramp-up

### Recommended Patterns

1. **Retry Logic**
   - Exponential backoff
   - Maximum retry attempts
   - Jitter to prevent thundering herd

2. **Circuit Breakers**
   - Fast-fail when service degraded
   - Automatic recovery detection
   - Prevent cascading failures

3. **Monitoring**
   - Write success rate
   - Write latency (p50, p99, p99.9)
   - Error rates by type
   - Replication lag

## IAM Permissions Required

For FIS to work with MRSC tables:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "DynamoDbPauseReplication",
      "Effect": "Allow",
      "Action": [
        "dynamodb:DescribeTable",
        "dynamodb:PutResourcePolicy",
        "dynamodb:GetResourcePolicy",
        "dynamodb:DeleteResourcePolicy"
      ],
      "Resource": ["arn:aws:dynamodb:*:*:table/*"]
    },
    {
      "Sid": "DynamoDbMrscPauseReplication",
      "Effect": "Allow",
      "Action": ["dynamodb:InjectError"],
      "Resource": ["*"]
    },
    {
      "Sid": "ResolveResourcesViaTags",
      "Effect": "Allow",
      "Action": "tag:GetResources",
      "Resource": "*"
    }
  ]
}
```

**Critical Permission:** `dynamodb:InjectError` is required for MRSC tables.

## Resource Tagging

Table must be tagged for FIS to target it:

```bash
aws dynamodb tag-resource \
  --resource-arn <table-arn> \
  --tags Key=DisruptDynamoDb,Value=Allowed
```

## Testing Methodology

### Correct Approach ✅

1. Start FIS experiment
2. **Immediately** test during active experiment
3. Verify experiment status is "running"
4. Test both writes and reads
5. Test after experiment completes

### Common Mistake ❌

Testing after experiment completes:
- Resource policies have expired
- Replication has resumed
- Behavior appears normal (misleading)

## Conclusion

FIS replication pause is an effective tool for testing MRSC application resilience:
- ✅ Successfully disrupts write operations
- ✅ Creates realistic failure scenarios
- ✅ Validates error handling and retry logic
- ✅ Tests recovery behavior

MRSC applications must be designed to handle write failures and elevated latency during regional disruptions.

## Commands Reference

```bash
# Setup MRSC table
python setup_mrsc_global_table.py

# Create FIS experiment
python create_fis_experiment.py

# Run FIS experiment
python run_fis_experiment.py

# Test during active experiment
python test_during_fis.py

# Cleanup
python cleanup.py
```
