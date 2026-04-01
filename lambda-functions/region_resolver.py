"""
Region Resolver Lambda Function
Resolves all_regions flag to actual list of enabled AWS regions
"""

import json
import boto3
import logging
import os

logger = logging.getLogger()
logger.setLevel(logging.INFO)

def lambda_handler(event, context):
    """
    Resolves regions for EBS migration workflow
    
    Input:
        - all_regions: true/false (optional)
        - regions: ["us-east-1", ...] (optional)
        - skip_root: true/false (optional)
        - dry_run: true/false (optional)
        - tag_filters: [...] (optional)
    
    Output:
        - regions: ["us-east-1", "us-east-2", ...]
        - skip_root: true/false
        - dry_run: true/false
        - tag_filters: [...]
    """
    
    try:
        logger.info(f"Resolving regions from input: {json.dumps(event)}")
        
        # Check if regions array contains "all" (case-insensitive)
        # Handle both 'regions' and 'Regions' (capital R from Step Functions input)
        provided_regions = event.get('regions', event.get('Regions', []))
        if provided_regions and any(r.lower() == 'all' for r in provided_regions):
            logger.info("'all' detected in regions array, fetching all enabled regions")
            ec2 = boto3.client('ec2')
            
            # Get all regions (enabled by default + opted-in)
            response = ec2.describe_regions(
                Filters=[
                    {
                        'Name': 'opt-in-status',
                        'Values': ['opt-in-not-required', 'opted-in']
                    }
                ]
            )
            
            regions = [r['RegionName'] for r in response['Regions']]
            logger.info(f"Resolved {len(regions)} enabled regions: {regions}")
        
        # Check if all_regions flag is set (backward compatibility)
        elif event.get('all_regions'):
            logger.info("all_regions flag detected, fetching all enabled regions")
            ec2 = boto3.client('ec2')
            
            # Get all regions (enabled by default + opted-in)
            response = ec2.describe_regions(
                Filters=[
                    {
                        'Name': 'opt-in-status',
                        'Values': ['opt-in-not-required', 'opted-in']
                    }
                ]
            )
            
            regions = [r['RegionName'] for r in response['Regions']]
            logger.info(f"Resolved {len(regions)} enabled regions: {regions}")
        
        elif event.get('regions') or event.get('Regions'):
            # Use explicitly provided regions (handle both cases)
            regions = event.get('regions', event.get('Regions', []))
            logger.info(f"Using provided regions: {regions}")
        
        else:
            # Default to deployment region
            regions = [os.environ.get('AWS_REGION', 'us-east-1')]
            logger.info(f"No regions specified, using default: {regions}")
        
        # Build output with all parameters
        # Handle tag_filters - support both formats:
        # 1. Already formatted: tag_filters = [{'key': 'x', 'value': 'y'}]
        # 2. Tags dict from Step Functions: Tags = {'x': 'y'}
        tag_filters = event.get('tag_filters', [])
        if not tag_filters:
            # Convert Tags dict to tag_filters array format
            tags_dict = event.get('Tags', event.get('tags', {}))
            if tags_dict:
                for key, value in tags_dict.items():
                    tag_filters.append({'key': key, 'value': value})
                logger.info(f"Converted Tags dict to tag_filters: {tag_filters}")
        else:
            logger.info(f"Using existing tag_filters: {tag_filters}")
        
        output = {
            'regions': regions,
            'skip_root': event.get('skip_root', event.get('SkipRoot', False)),
            'dry_run': event.get('dry_run', event.get('DryRun', True)),
            'tag_filters': tag_filters
        }
        
        logger.info(f"Region resolution output: {json.dumps(output)}")
        
        logger.info(f"Region resolution complete: {len(regions)} regions")
        return output
        
    except Exception as e:
        logger.error(f"Error resolving regions: {str(e)}")
        raise
