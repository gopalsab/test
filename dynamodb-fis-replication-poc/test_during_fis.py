#!/usr/bin/env python3
"""
Test DynamoDB MRSC behavior during active FIS experiment
This script should be run DURING an active FIS pause replication experiment
"""
import boto3
import time
import uuid
from datetime import datetime
from colorama import Fore, Style, init

init(autoreset=True)

def test_write_and_replication():
    """Test if writes work and if replication actually happens"""
    
    # Clients for different regions
    primary_client = boto3.client('dynamodb', region_name='us-east-1')
    secondary_client = boto3.client('dynamodb', region_name='us-east-2')
    
    table_name = 'fis-mrsc-test-table'
    
    print(f"{Fore.CYAN}{'='*70}")
    print(f"{Fore.CYAN}Testing MRSC During Active FIS Experiment")
    print(f"{Fore.CYAN}{'='*70}\n")
    
    # Test 1: Write to primary
    item_id = str(uuid.uuid4())[:8]
    timestamp = str(int(time.time() * 1000))  # Unix timestamp in milliseconds
    
    print(f"{Fore.YELLOW}Test 1: Writing to primary (us-east-1)...")
    print(f"  Item ID: {item_id}")
    print(f"  Timestamp: {timestamp}")
    
    try:
        start = time.time()
        primary_client.put_item(
            TableName=table_name,
            Item={
                'id': {'S': item_id},
                'timestamp': {'N': timestamp},
                'test': {'S': 'fis-active-test'},
                'data': {'S': f'Written during FIS at {datetime.utcnow().isoformat()}'}
            }
        )
        write_time = (time.time() - start) * 1000
        print(f"{Fore.GREEN}  ✓ Write successful: {write_time:.2f}ms")
    except Exception as e:
        print(f"{Fore.RED}  ✗ Write failed: {e}")
        return
    
    # Test 2: Immediate read from secondary (should work with MRSC)
    print(f"\n{Fore.YELLOW}Test 2: Immediate read from secondary (us-east-2)...")
    
    try:
        start = time.time()
        response = secondary_client.get_item(
            TableName=table_name,
            Key={
                'id': {'S': item_id},
                'timestamp': {'N': timestamp}
            },
            ConsistentRead=False  # MRSC provides strong consistency even for eventually consistent reads
        )
        read_time = (time.time() - start) * 1000
        
        if 'Item' in response:
            print(f"{Fore.GREEN}  ✓ Item found in secondary: {read_time:.2f}ms")
            print(f"{Fore.GREEN}  ✓ MRSC coordination is working!")
            print(f"{Fore.CYAN}  Data: {response['Item'].get('data', {}).get('S', 'N/A')}")
        else:
            print(f"{Fore.RED}  ✗ Item NOT found in secondary")
            print(f"{Fore.RED}  ✗ This suggests replication is actually paused!")
    except Exception as e:
        print(f"{Fore.RED}  ✗ Read failed: {e}")
    
    # Test 3: Check resource policies
    print(f"\n{Fore.YELLOW}Test 3: Checking resource policies...")
    
    try:
        policy_response = primary_client.get_resource_policy(
            ResourceArn=f'arn:aws:dynamodb:us-east-1:130928527676:table/{table_name}'
        )
        
        if 'Policy' in policy_response and policy_response['Policy']:
            print(f"{Fore.YELLOW}  ⚠ FIS deny policies are active")
            print(f"{Fore.CYAN}  Policy preview:")
            import json
            policy = json.loads(policy_response['Policy'])
            for stmt in policy.get('Statement', []):
                if 'DoNotModifyFis' in stmt.get('Sid', ''):
                    print(f"    - Denying: {stmt.get('Action')}")
                    print(f"    - Principal: {stmt.get('Condition', {}).get('ArnEquals', {}).get('aws:PrincipalArn', 'N/A')}")
        else:
            print(f"{Fore.GREEN}  ✓ No FIS policies active (experiment may have ended)")
    except Exception as e:
        print(f"{Fore.YELLOW}  ⚠ Could not check policies: {e}")
    
    # Test 4: Check table status in both regions
    print(f"\n{Fore.YELLOW}Test 4: Checking table status in both regions...")
    
    for region, client in [('us-east-1', primary_client), ('us-east-2', secondary_client)]:
        try:
            table_info = client.describe_table(TableName=table_name)
            status = table_info['Table']['TableStatus']
            print(f"  {region}: {status}")
        except Exception as e:
            print(f"  {region}: Error - {e}")
    
    # Test 5: Multiple rapid writes to see if coordination is affected
    print(f"\n{Fore.YELLOW}Test 5: Rapid writes test (10 items)...")
    
    success_count = 0
    total_time = 0
    
    for i in range(10):
        item_id = str(uuid.uuid4())[:8]
        timestamp = str(int(time.time() * 1000))
        try:
            start = time.time()
            primary_client.put_item(
                TableName=table_name,
                Item={
                    'id': {'S': item_id},
                    'timestamp': {'N': timestamp},
                    'test': {'S': 'rapid-write-test'},
                    'iteration': {'N': str(i)}
                }
            )
            elapsed = (time.time() - start) * 1000
            total_time += elapsed
            success_count += 1
            print(f"  Write {i+1}: {elapsed:.2f}ms", end='\r')
        except Exception as e:
            print(f"\n  Write {i+1} failed: {e}")
    
    avg_time = total_time / success_count if success_count > 0 else 0
    print(f"\n  {Fore.GREEN}✓ {success_count}/10 writes successful")
    print(f"  Average latency: {avg_time:.2f}ms")
    
    print(f"\n{Fore.CYAN}{'='*70}")
    print(f"{Fore.CYAN}Test Complete")
    print(f"{Fore.CYAN}{'='*70}\n")

if __name__ == '__main__':
    print(f"\n{Fore.YELLOW}⚠ This script should be run DURING an active FIS experiment")
    print(f"{Fore.YELLOW}⚠ Start the FIS experiment first, then run this script\n")
    
    input("Press Enter when FIS experiment is running...")
    
    test_write_and_replication()
