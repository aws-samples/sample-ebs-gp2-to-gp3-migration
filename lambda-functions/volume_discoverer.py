import json
import boto3
import os
import uuid
from datetime import datetime
from ebs_migration_shared import EBSMigrationShared

def lambda_handler(event, context):
    """
    Hybrid Volume Discoverer: S3 for data + DynamoDB for job tracking
    Supports both single-region (parallel) and multi-region (sequential) modes
    """
    # Log the incoming event for debugging
    import logging
    logger = logging.getLogger()
    logger.info(f"VolumeDiscoverer received event: {json.dumps(event)}")
    
    # Check if this is single-region mode (called from Step Functions Map)
    single_region_mode = 'region' in event and isinstance(event['region'], str)
    
    if single_region_mode:
        # Single region mode for parallel execution
        # Initialize shared library WITHOUT region (it will be passed to discover_volumes_in_region)
        shared = EBSMigrationShared()
        logger.info(f"Single-region mode detected: {event['region']}")
        return handle_single_region(event, shared)
    else:
        # Multi-region mode (backward compatibility)
        shared = EBSMigrationShared()
        logger.info(f"Multi-region mode detected")
        return handle_multi_region(event, shared)

def handle_single_region(event, shared):
    """
    Handle single region discovery (for parallel Step Functions execution)
    """
    region = event['region']
    tag_filters = event.get('tag_filters')
    skip_root = event.get('skip_root', False)
    
    # Generate job ID (will be same across all parallel executions via context)
    job_id = event.get('job_id', str(uuid.uuid4()))
    
    # Log the region being processed
    shared.logger.info(f"Processing region: {region} with tag_filters: {tag_filters}")
    
    try:
        # Discover volumes in this region
        region_result = shared.discover_volumes_in_region(region, tag_filters, skip_root)
        
        shared.logger.info(f"Discovery result for {region}: {region_result['status']}, {region_result['total_count']} volumes")
        
        if region_result['status'] == 'success':
            region_volumes = region_result['volumes']
            
            # Store region volumes in S3
            region_s3_key = f"volume-discovery/{job_id}/{region}/volumes.json"
            shared.upload_to_s3(region_volumes, region_s3_key)
            
            shared.logger.info(f"Uploaded {len(region_volumes)} volumes to S3: {region_s3_key}")
            
            # Return single regional result
            return {
                'job_id': job_id,
                's3_bucket': os.environ.get('S3_LOG_BUCKET', 'ebs-migration-logs'),
                'regional_results': [{
                    'region': region,
                    'count': len(region_volumes),
                    'size_gb': sum(v['Size'] for v in region_volumes),
                    's3_key': region_s3_key
                }]
            }
        else:
            # No volumes found in region
            shared.logger.info(f"No volumes found in {region}")
            return {
                'job_id': job_id,
                's3_bucket': os.environ.get('S3_LOG_BUCKET', 'ebs-migration-logs'),
                'regional_results': [{
                    'region': region,
                    'count': 0,
                    'size_gb': 0
                }]
            }
    except Exception as e:
        shared.logger.error(f"Error discovering volumes in {region}: {str(e)}")
        # Return empty result for this region
        return {
            'job_id': job_id,
            's3_bucket': os.environ.get('S3_LOG_BUCKET', 'ebs-migration-logs'),
            'regional_results': [{
                'region': region,
                'count': 0,
                'size_gb': 0,
                'error': str(e)
            }]
        }

def handle_multi_region(event, shared):
    """
    Handle multi-region discovery (backward compatibility)
    """
    # Generate job ID
    job_id = str(uuid.uuid4())
    
    try:
        # Initialize DynamoDB for job tracking
        dynamodb = boto3.resource('dynamodb')
        jobs_table = dynamodb.Table(os.environ.get('JOBS_TABLE', 'ebs-migration-jobs'))
        
        # Create job record
        jobs_table.put_item(Item={
            'job_id': job_id,
            'status': 'RUNNING',
            'created_at': datetime.utcnow().isoformat(),
            'job_type': 'VOLUME_DISCOVERY',
            'regions': event.get('regions', []),
            'total_volumes': 0
        })
        
        # Discover volumes using shared library (handles datetime serialization)
        if event.get('all_regions'):
            ec2 = boto3.client('ec2')
            regions = [r['RegionName'] for r in ec2.describe_regions()['Regions']]
        else:
            regions = event.get('regions', [os.environ.get('AWS_REGION', 'us-east-1')])
        tag_filters = event.get('tag_filters')
        skip_root = event.get('skip_root', False)
        
        all_volumes = []
        for region in regions:
            try:
                region_result = shared.discover_volumes_in_region(region, tag_filters, skip_root)
                if region_result['status'] == 'success':
                    all_volumes.extend(region_result['volumes'])
            except Exception as e:
                shared.logger.error(f"Error discovering volumes in {region}: {str(e)}")
        
        # Store data in S3
        s3_key = f"volume-discovery/{job_id}/volumes.json"
        shared.upload_to_s3(all_volumes, s3_key)
        
        # Update job with results
        jobs_table.update_item(
            Key={'job_id': job_id},
            UpdateExpression='SET #status = :status, total_volumes = :total, s3_key = :s3_key, completed_at = :completed',
            ExpressionAttributeNames={'#status': 'status'},
            ExpressionAttributeValues={
                ':status': 'COMPLETED',
                ':total': len(all_volumes),
                ':s3_key': s3_key,
                ':completed': datetime.utcnow().isoformat()
            }
        )
        
        # Create regional_results format for cost_analyzer compatibility
        regional_results = []
        for region in regions:
            region_volumes = [v for v in all_volumes if v.get('Region') == region]
            if region_volumes:
                # Store region volumes in separate S3 key
                region_s3_key = f"volume-discovery/{job_id}/{region}/volumes.json"
                shared.upload_to_s3(region_volumes, region_s3_key)
                
                regional_results.append({
                    'region': region,
                    'count': len(region_volumes),
                    'size_gb': sum(v['Size'] for v in region_volumes),
                    's3_key': region_s3_key
                })
            else:
                regional_results.append({
                    'region': region,
                    'count': 0,
                    'size_gb': 0
                })
        
        # Return format compatible with cost_analyzer.py
        return {
            'job_id': job_id,
            's3_bucket': os.environ.get('S3_LOG_BUCKET', 'ebs-migration-logs'),
            'regional_results': regional_results,
            'summary': {
                'total_gp2_volumes': len(all_volumes),
                'regions_scanned': len(regions)
            }
        }
        
    except Exception as e:
        # Update job with error
        try:
            jobs_table.update_item(
                Key={'job_id': job_id},
                UpdateExpression='SET #status = :status, error_message = :error',
                ExpressionAttributeNames={'#status': 'status'},
                ExpressionAttributeValues={
                    ':status': 'FAILED',
                    ':error': str(e)
                }
            )
        except:
            pass
            
        shared.logger.error(f"Volume discovery failed: {str(e)}")
        raise e