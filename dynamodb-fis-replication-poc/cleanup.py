#!/usr/bin/env python3
"""
Cleanup resources created for FIS testing
"""
import boto3
import yaml
import time
from colorama import Fore, Style, init

init(autoreset=True)

def load_config():
    with open('config.yaml', 'r') as f:
        return yaml.safe_load(f)

def delete_global_table(primary_region, secondary_region, table_name):
    """Delete global table and replicas"""
    dynamodb_primary = boto3.client('dynamodb', region_name=primary_region)
    
    print(f"{Fore.YELLOW}Removing replica from {secondary_region}...")
    try:
        dynamodb_primary.update_table(
            TableName=table_name,
            ReplicaUpdates=[
                {
                    'Delete': {
                        'RegionName': secondary_region
                    }
                }
            ]
        )
        print(f"{Fore.GREEN}✓ Replica removal initiated")
        
        # Wait for replica to be removed
        print(f"Waiting for replica removal...")
        time.sleep(30)
        
    except Exception as e:
        print(f"{Fore.YELLOW}⚠ Replica removal: {e}")
    
    # Delete table from primary region
    print(f"\n{Fore.YELLOW}Deleting table from {primary_region}...")
    try:
        dynamodb_primary.delete_table(TableName=table_name)
        print(f"{Fore.GREEN}✓ Table deletion initiated")
        
        # Wait for deletion
        waiter = dynamodb_primary.get_waiter('table_not_exists')
        print(f"Waiting for table deletion...")
        waiter.wait(TableName=table_name)
        print(f"{Fore.GREEN}✓ Table deleted")
        
    except Exception as e:
        print(f"{Fore.RED}✗ Table deletion failed: {e}")

def delete_fis_template(region):
    """Delete FIS experiment template"""
    try:
        with open('.fis_template_id', 'r') as f:
            template_id = f.read().strip()
    except FileNotFoundError:
        print(f"{Fore.YELLOW}⚠ No FIS template ID found")
        return
    
    fis = boto3.client('fis', region_name=region)
    
    print(f"\n{Fore.YELLOW}Deleting FIS experiment template...")
    try:
        fis.delete_experiment_template(id=template_id)
        print(f"{Fore.GREEN}✓ FIS template deleted")
    except Exception as e:
        print(f"{Fore.RED}✗ Template deletion failed: {e}")

def delete_iam_role(role_name):
    """Delete IAM role and policies"""
    iam = boto3.client('iam')
    
    print(f"\n{Fore.YELLOW}Deleting IAM role {role_name}...")
    
    try:
        # Delete inline policies
        response = iam.list_role_policies(RoleName=role_name)
        for policy_name in response['PolicyNames']:
            iam.delete_role_policy(RoleName=role_name, PolicyName=policy_name)
            print(f"{Fore.GREEN}✓ Deleted policy: {policy_name}")
        
        # Delete role
        iam.delete_role(RoleName=role_name)
        print(f"{Fore.GREEN}✓ IAM role deleted")
        
    except iam.exceptions.NoSuchEntityException:
        print(f"{Fore.YELLOW}⚠ Role not found")
    except Exception as e:
        print(f"{Fore.RED}✗ Role deletion failed: {e}")

def cleanup_local_files():
    """Remove local tracking files"""
    import os
    
    files_to_remove = ['.fis_template_id', '.fis_experiment_id']
    
    print(f"\n{Fore.YELLOW}Cleaning up local files...")
    for filename in files_to_remove:
        if os.path.exists(filename):
            os.remove(filename)
            print(f"{Fore.GREEN}✓ Removed {filename}")

def main():
    print(f"{Fore.CYAN}{'='*60}")
    print(f"{Fore.CYAN}Cleanup FIS Testing Resources")
    print(f"{Fore.CYAN}{'='*60}\n")
    
    config = load_config()
    
    print(f"{Fore.RED}WARNING: This will delete:")
    print(f"  - DynamoDB global table: {config['dynamodb']['table_name']}")
    print(f"  - FIS experiment template")
    print(f"  - IAM role: {config['fis']['role_name']}")
    print(f"  - Local tracking files\n")
    
    response = input(f"{Fore.YELLOW}Continue with cleanup? (yes/no): ")
    if response.lower() != 'yes':
        print(f"{Fore.YELLOW}Cleanup cancelled")
        return
    
    # Delete global table
    delete_global_table(
        config['aws']['primary_region'],
        config['aws']['secondary_region'],
        config['dynamodb']['table_name']
    )
    
    # Delete FIS template
    delete_fis_template(config['aws']['primary_region'])
    
    # Delete IAM role
    delete_iam_role(config['fis']['role_name'])
    
    # Cleanup local files
    cleanup_local_files()
    
    print(f"\n{Fore.GREEN}{'='*60}")
    print(f"{Fore.GREEN}Cleanup Complete!")
    print(f"{Fore.GREEN}{'='*60}")

if __name__ == '__main__':
    main()
