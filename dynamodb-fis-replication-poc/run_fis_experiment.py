#!/usr/bin/env python3
"""
Execute AWS FIS Experiment to pause DynamoDB replication
"""
import boto3
import yaml
import time
from colorama import Fore, Style, init

init(autoreset=True)

def load_config():
    with open('config.yaml', 'r') as f:
        return yaml.safe_load(f)

def load_template_id():
    """Load saved template ID"""
    try:
        with open('.fis_template_id', 'r') as f:
            return f.read().strip()
    except FileNotFoundError:
        print(f"{Fore.RED}✗ Template ID not found. Run create_fis_experiment.py first.")
        return None

def start_experiment(template_id, region):
    """Start FIS experiment"""
    fis = boto3.client('fis', region_name=region)
    
    try:
        response = fis.start_experiment(
            experimentTemplateId=template_id,
            tags={
                'StartedBy': 'POC-Script',
                'StartTime': time.strftime('%Y-%m-%d-%H-%M-%S')
            }
        )
        
        experiment_id = response['experiment']['id']
        print(f"{Fore.GREEN}✓ Started FIS experiment")
        print(f"  Experiment ID: {experiment_id}")
        return experiment_id
    except Exception as e:
        print(f"{Fore.RED}✗ Failed to start experiment: {e}")
        return None

def monitor_experiment(experiment_id, region):
    """Monitor experiment status"""
    fis = boto3.client('fis', region_name=region)
    
    print(f"\n{Fore.CYAN}Monitoring experiment progress...")
    
    while True:
        try:
            response = fis.get_experiment(id=experiment_id)
            experiment = response['experiment']
            
            state = experiment['state']['status']
            
            if state == 'running':
                print(f"{Fore.YELLOW}⏳ Experiment running...")
            elif state == 'completed':
                print(f"{Fore.GREEN}✓ Experiment completed successfully")
                break
            elif state == 'failed':
                print(f"{Fore.RED}✗ Experiment failed")
                reason = experiment['state'].get('reason', 'Unknown')
                print(f"  Reason: {reason}")
                break
            elif state == 'stopped':
                print(f"{Fore.YELLOW}⚠ Experiment stopped")
                break
            
            time.sleep(10)
        except KeyboardInterrupt:
            print(f"\n{Fore.YELLOW}Monitoring interrupted. Experiment continues running.")
            break
        except Exception as e:
            print(f"{Fore.RED}✗ Error monitoring experiment: {e}")
            break

def get_experiment_details(experiment_id, region):
    """Get detailed experiment information"""
    fis = boto3.client('fis', region_name=region)
    
    try:
        response = fis.get_experiment(id=experiment_id)
        experiment = response['experiment']
        
        print(f"\n{Fore.CYAN}{'='*60}")
        print(f"{Fore.CYAN}Experiment Details")
        print(f"{Fore.CYAN}{'='*60}\n")
        
        print(f"ID: {experiment['id']}")
        print(f"Template ID: {experiment['experimentTemplateId']}")
        print(f"State: {experiment['state']['status']}")
        print(f"Start Time: {experiment.get('startTime', 'N/A')}")
        print(f"End Time: {experiment.get('endTime', 'N/A')}")
        
        if 'actions' in experiment:
            print(f"\nActions:")
            for action_name, action_data in experiment['actions'].items():
                print(f"  - {action_name}: {action_data.get('state', {}).get('status', 'Unknown')}")
        
    except Exception as e:
        print(f"{Fore.RED}✗ Error getting experiment details: {e}")

def main():
    print(f"{Fore.CYAN}{'='*60}")
    print(f"{Fore.CYAN}AWS FIS Experiment Execution")
    print(f"{Fore.CYAN}{'='*60}\n")
    
    config = load_config()
    region = config['aws']['primary_region']
    
    template_id = load_template_id()
    if not template_id:
        return
    
    print(f"Template ID: {template_id}")
    print(f"Region: {region}")
    print(f"Duration: {config['fis']['duration_minutes']} minutes\n")
    
    # Confirm before starting
    response = input(f"{Fore.YELLOW}Start FIS experiment? This will pause replication. (yes/no): ")
    if response.lower() != 'yes':
        print(f"{Fore.YELLOW}Experiment cancelled")
        return
    
    print(f"\n{Fore.YELLOW}Starting experiment...")
    experiment_id = start_experiment(template_id, region)
    
    if experiment_id:
        # Save experiment ID
        with open('.fis_experiment_id', 'w') as f:
            f.write(experiment_id)
        
        # Monitor experiment
        monitor_experiment(experiment_id, region)
        
        # Show final details
        get_experiment_details(experiment_id, region)
        
        print(f"\n{Fore.GREEN}{'='*60}")
        print(f"{Fore.GREEN}Experiment Complete")
        print(f"{Fore.GREEN}{'='*60}")
        print(f"\nExperiment ID saved to .fis_experiment_id")
        print(f"Check monitor_replication.py for replication status")

if __name__ == '__main__':
    main()
