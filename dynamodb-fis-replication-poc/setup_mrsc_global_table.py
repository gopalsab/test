#!/usr/bin/env python3
"""
Setup DynamoDB Global Table with Multi-Region Strong Consistency (MRSC)
MRSC requires 3 regions: 2 full replicas + 1 witness (or 3 full replicas)
"""
import boto3
import yaml
import time
from colorama import Fore, Style, init

init(autoreset=True)

def load_config():
    with open('config.yaml', 'r') as f:
        return yaml.safe_load(f)

def create_table_in_region(region, table_name):
    """Create DynamoDB table in primary region"""
    dynamodb = boto3.client('dynamodb', region_name=region)
    
    try:
        response = dynamodb.create_table(
            TableName=table_name,
            KeySchema=[
                {'AttributeName': 'id', 'KeyType': 'HASH'},
                {'AttributeName': 'timestamp', 'KeyType': 'RANGE'}
            ],
            AttributeDefinitions=[
                {'AttributeName': 'id', 'AttributeType': 'S'},
                {'AttributeName': 'timestamp', 'AttributeType': 'N'}
            ],
            BillingMode='PAY_PER_REQUEST',
            StreamSpecification={
                'StreamEnabled': True,
                'StreamViewType': 'NEW_AND_OLD_IMAGES'
            },
            Tags=[
                {'Key': 'Purpose', 'Value': 'FIS-MRSC-Testing'},
                {'Key': 'Environment', 'Value': 'POC'},
                {'Key': 'ConsistencyMode', 'Value': 'MRSC'}
            ]
        )
        print(f"{Fore.GREEN}✓ Created table in {region}")
        return response
    except dynamodb.exceptions.ResourceInUseException:
        print(f"{Fore.YELLOW}⚠ Table already exists in {region}")
        return None

def wait_for_table_active(region, table_name):
    """Wait for table to become active"""
    dynamodb = boto3.client('dynamodb', region_name=region)
    waiter = dynamodb.get_waiter('table_exists')
    
    print(f"Waiting for table to become active in {region}...")
    waiter.wait(TableName=table_name)
    print(f"{Fore.GREEN}✓ Table active in {region}")

def create_mrsc_global_table(primary_region, secondary_region, witness_region, table_name, use_witness=True):
    """Create MRSC global table with 3 regions"""
    dynamodb = boto3.client('dynamodb', region_name=primary_region)
    
    print(f"\n{Fore.CYAN}Configuring MRSC Global Table...")
    print(f"  Primary: {primary_region} (full replica)")
    print(f"  Secondary: {secondary_region} (full replica)")
    print(f"  Witness: {witness_region} ({'witness only' if use_witness else 'full replica'})")
    
    # Build replica updates
    replica_updates = [
        {'Create': {'RegionName': secondary_region}}
    ]
    
    # Build witness updates if using witness mode
    witness_updates = []
    if use_witness:
        witness_updates = [
            {'Create': {'RegionName': witness_region}}
        ]
    else:
        # Add third region as full replica
        replica_updates.append({'Create': {'RegionName': witness_region}})
    
    try:
        update_params = {
            'TableName': table_name,
            'ReplicaUpdates': replica_updates,
            'MultiRegionConsistency': 'STRONG'
        }
        
        if witness_updates:
            update_params['GlobalTableWitnessUpdates'] = witness_updates
        
        response = dynamodb.update_table(**update_params)
        
        print(f"{Fore.GREEN}✓ MRSC global table configuration initiated")
        print(f"{Fore.CYAN}  Consistency Mode: STRONG (Multi-Region Strong Consistency)")
        
        return response
    except Exception as e:
        print(f"{Fore.RED}✗ Error creating MRSC global table: {e}")
        print(f"\n{Fore.YELLOW}Common issues:")
        print(f"  - Table must be empty when enabling MRSC")
        print(f"  - MRSC may not be available in all regions")
        print(f"  - Check AWS documentation for supported regions")
        return None

def verify_mrsc_configuration(primary_region, table_name):
    """Verify MRSC configuration"""
    dynamodb = boto3.client('dynamodb', region_name=primary_region)
    
    try:
        response = dynamodb.describe_table(TableName=table_name)
        table = response['Table']
        
        print(f"\n{Fore.CYAN}{'='*60}")
        print(f"{Fore.CYAN}MRSC Global Table Configuration")
        print(f"{Fore.CYAN}{'='*60}\n")
        
        print(f"Table: {table_name}")
        print(f"Status: {table['TableStatus']}")
        
        # Check for MRSC configuration
        mrsc_enabled = table.get('MultiRegionConsistency') == 'STRONG'
        print(f"MRSC Enabled: {mrsc_enabled}")
        
        if mrsc_enabled:
            print(f"{Fore.GREEN}✓ Multi-Region Strong Consistency is ENABLED")
        else:
            print(f"{Fore.YELLOW}⚠ Multi-Region Strong Consistency is NOT enabled")
            print(f"  This is a standard global table with eventual consistency")
        
        # Show replicas
        replicas = table.get('Replicas', [])
        print(f"\nReplicas ({len(replicas)}):")
        for replica in replicas:
            region = replica.get('RegionName', 'Unknown')
            status = replica.get('ReplicaStatus', 'Unknown')
            is_witness = replica.get('GlobalTableWitness', False)
            
            replica_type = "Witness" if is_witness else "Full Replica"
            print(f"  - {region}: {status} ({replica_type})")
        
        # Show witnesses if any
        witnesses = table.get('GlobalTableWitnesses', [])
        if witnesses:
            print(f"\nWitnesses ({len(witnesses)}):")
            for witness in witnesses:
                region = witness.get('RegionName', 'Unknown')
                status = witness.get('WitnessStatus', 'Unknown')
                print(f"  - {region}: {status}")
        
        return mrsc_enabled
        
    except Exception as e:
        print(f"{Fore.RED}✗ Error verifying configuration: {e}")
        return False

def main():
    print(f"{Fore.CYAN}{'='*60}")
    print(f"{Fore.CYAN}DynamoDB MRSC Global Table Setup")
    print(f"{Fore.CYAN}{'='*60}\n")
    
    config = load_config()
    primary_region = config['aws']['primary_region']
    secondary_region = config['aws']['secondary_region']
    witness_region = config['aws'].get('witness_region', 'eu-west-1')
    table_name = config['dynamodb']['table_name']
    enable_mrsc = config['dynamodb'].get('enable_mrsc', False)
    use_witness = config['dynamodb'].get('use_witness', True)
    
    if not enable_mrsc:
        print(f"{Fore.RED}✗ MRSC is not enabled in config.yaml")
        print(f"  Set 'enable_mrsc: true' to create MRSC global table")
        return
    
    print(f"{Fore.YELLOW}MRSC Configuration:")
    print(f"  Primary Region: {primary_region}")
    print(f"  Secondary Region: {secondary_region}")
    print(f"  Witness Region: {witness_region}")
    print(f"  Table Name: {table_name}")
    print(f"  Use Witness: {use_witness}\n")
    
    print(f"{Fore.YELLOW}⚠ Important MRSC Requirements:")
    print(f"  - Requires 3 AWS regions")
    print(f"  - Table must be EMPTY when enabling MRSC")
    print(f"  - Higher write latency (cross-region coordination)")
    print(f"  - Strong consistency across all regions\n")
    
    response = input(f"{Fore.YELLOW}Continue with MRSC setup? (yes/no): ")
    if response.lower() != 'yes':
        print(f"{Fore.YELLOW}Setup cancelled")
        return
    
    # Step 1: Create table in primary region
    print(f"\n{Fore.YELLOW}Step 1: Creating table in primary region...")
    create_table_in_region(primary_region, table_name)
    wait_for_table_active(primary_region, table_name)
    
    # Wait for table to stabilize
    print(f"\n{Fore.YELLOW}Waiting for table to stabilize...")
    time.sleep(10)
    
    # Step 2: Configure MRSC with replicas and witness
    print(f"\n{Fore.YELLOW}Step 2: Configuring MRSC global table...")
    result = create_mrsc_global_table(
        primary_region, 
        secondary_region, 
        witness_region, 
        table_name,
        use_witness
    )
    
    if not result:
        print(f"\n{Fore.RED}Failed to configure MRSC. Check error messages above.")
        return
    
    # Wait for replication to initialize
    print(f"\n{Fore.YELLOW}Step 3: Waiting for MRSC replication to initialize...")
    print(f"  This may take several minutes...")
    time.sleep(30)
    
    # Step 3: Verify MRSC configuration
    print(f"\n{Fore.YELLOW}Step 4: Verifying MRSC configuration...")
    mrsc_enabled = verify_mrsc_configuration(primary_region, table_name)
    
    if mrsc_enabled:
        print(f"\n{Fore.GREEN}{'='*60}")
        print(f"{Fore.GREEN}MRSC Global Table Setup Complete!")
        print(f"{Fore.GREEN}{'='*60}")
        print(f"\n{Fore.CYAN}Next Steps:")
        print(f"  1. Test MRSC consistency: ./test_mrsc_consistency.py --consistency")
        print(f"  2. Create FIS experiment: ./create_fis_experiment.py")
        print(f"  3. Run FIS test: ./run_fis_experiment.py")
    else:
        print(f"\n{Fore.YELLOW}{'='*60}")
        print(f"{Fore.YELLOW}Setup completed but MRSC may not be fully enabled")
        print(f"{Fore.YELLOW}{'='*60}")
        print(f"\n{Fore.CYAN}Possible reasons:")
        print(f"  - MRSC not available in selected regions")
        print(f"  - Table not empty when enabling MRSC")
        print(f"  - Configuration still propagating (check again in a few minutes)")

if __name__ == '__main__':
    main()
