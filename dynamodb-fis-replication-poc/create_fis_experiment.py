#!/usr/bin/env python3
"""
Create AWS FIS Experiment Template for DynamoDB Global Table Replication Pause
"""
import boto3
import yaml
import json
from colorama import Fore, Style, init

init(autoreset=True)

def load_config():
    with open('config.yaml', 'r') as f:
        return yaml.safe_load(f)

def create_fis_role(role_name):
    """Create IAM role for FIS experiments"""
    iam = boto3.client('iam')
    
    trust_policy = {
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"Service": "fis.amazonaws.com"},
            "Action": "sts:AssumeRole"
        }]
    }
    
    try:
        response = iam.create_role(
            RoleName=role_name,
            AssumeRolePolicyDocument=json.dumps(trust_policy),
            Description='Role for FIS DynamoDB experiments'
        )
        print(f"{Fore.GREEN}✓ Created IAM role: {role_name}")
        role_arn = response['Role']['Arn']
    except iam.exceptions.EntityAlreadyExistsException:
        print(f"{Fore.YELLOW}⚠ Role already exists: {role_name}")
        response = iam.get_role(RoleName=role_name)
        role_arn = response['Role']['Arn']
    
    # Attach policy for DynamoDB and FIS actions (from AWS FIS documentation)
    policy_document = {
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
                "Resource": [
                    "arn:aws:dynamodb:*:*:table/*"
                ]
            },
            {
                "Sid": "DynamoDbMrscPauseReplication",
                "Effect": "Allow",
                "Action": [
                    "dynamodb:InjectError"
                ],
                "Resource": ["*"]
            },
            {
                "Sid": "ResolveResourcesViaTags",
                "Effect": "Allow",
                "Action": "tag:GetResources",
                "Resource": "*"
            },
            {
                "Sid": "CloudWatchLogs",
                "Effect": "Allow",
                "Action": [
                    "logs:CreateLogGroup",
                    "logs:CreateLogStream",
                    "logs:PutLogEvents"
                ],
                "Resource": "*"
            }
        ]
    }
    
    policy_name = f"{role_name}Policy"
    try:
        iam.put_role_policy(
            RoleName=role_name,
            PolicyName=policy_name,
            PolicyDocument=json.dumps(policy_document)
        )
        print(f"{Fore.GREEN}✓ Attached policy to role")
    except Exception as e:
        print(f"{Fore.YELLOW}⚠ Policy attachment: {e}")
    
    return role_arn

def get_account_id():
    """Get AWS account ID"""
    sts = boto3.client('sts')
    return sts.get_caller_identity()['Account']

def create_experiment_template(config, role_arn):
    """Create FIS experiment template"""
    fis = boto3.client('fis', region_name=config['aws']['primary_region'])
    
    duration_minutes = config['fis']['duration_minutes']
    
    # Use resource tags to target tables (as per AWS FIS documentation)
    # The table must have the tag DisruptDynamoDb=Allowed
    template = {
        'description': 'Pause DynamoDB Global Table replication to test application resilience',
        'targets': {
            'Tables': {
                'resourceType': 'aws:dynamodb:global-table',
                'resourceTags': {
                    'DisruptDynamoDb': 'Allowed'
                },
                'selectionMode': 'ALL'
            }
        },
        'actions': {
            'PauseReplication': {
                'actionId': 'aws:dynamodb:global-table-pause-replication',
                'parameters': {
                    'duration': f'PT{duration_minutes}M'
                },
                'targets': {
                    'Tables': 'Tables'
                }
            }
        },
        'stopConditions': [
            {
                'source': 'none'
            }
        ],
        'roleArn': role_arn,
        'tags': {
            'Name': config['fis']['experiment_name'],
            'Purpose': 'Replication-Testing'
        },
        'experimentOptions': {
            'emptyTargetResolutionMode': 'skip'
        }
    }
    
    try:
        response = fis.create_experiment_template(**template)
        template_id = response['experimentTemplate']['id']
        print(f"{Fore.GREEN}✓ Created FIS experiment template")
        print(f"  Template ID: {template_id}")
        return template_id
    except Exception as e:
        print(f"{Fore.RED}✗ Error creating template: {e}")
        return None

def main():
    print(f"{Fore.CYAN}{'='*60}")
    print(f"{Fore.CYAN}AWS FIS Experiment Template Creation")
    print(f"{Fore.CYAN}{'='*60}\n")
    
    config = load_config()
    
    # Get account ID
    account_id = get_account_id()
    print(f"AWS Account ID: {account_id}\n")
    
    print(f"{Fore.YELLOW}Step 1: Creating IAM role for FIS...")
    role_arn = create_fis_role(config['fis']['role_name'])
    print(f"  Role ARN: {role_arn}\n")
    
    print(f"{Fore.YELLOW}Step 2: Creating FIS experiment template...")
    template_id = create_experiment_template(config, role_arn)
    
    if template_id:
        print(f"\n{Fore.GREEN}{'='*60}")
        print(f"{Fore.GREEN}FIS Template Created Successfully!")
        print(f"{Fore.GREEN}{'='*60}")
        print(f"\nTemplate ID: {template_id}")
        print(f"Duration: {config['fis']['duration_minutes']} minutes")
        print(f"Target Table: {config['dynamodb']['table_name']}")
        
        # Save template ID for later use
        with open('.fis_template_id', 'w') as f:
            f.write(template_id)
        print(f"\n{Fore.CYAN}Template ID saved to .fis_template_id")

if __name__ == '__main__':
    main()
