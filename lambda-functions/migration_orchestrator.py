#!/usr/bin/env python3
"""
EBS Migration Orchestrator Lambda Function
Extracts proven migration logic from migrate-gp2-gp3.sh and migrate-gp2-gp3-enterprise.sh
Provides enterprise-grade GP2 to GP3 migration with safety controls and monitoring
"""

import json
import boto3
import logging
from typing import Dict, List, Optional, Tuple
from datetime import datetime, timezone
import time
import os
from concurrent.futures import ThreadPoolExecutor, as_completed
import csv  # CSV write-only — no untrusted input is read, so formula injection risk does not apply

def publish_migration_metrics(volumes_migrated: int, total_savings: float, success_rate: float):
    """Publish custom CloudWatch metrics for dashboard"""
    try:
        cloudwatch = boto3.client('cloudwatch')
        cloudwatch.put_metric_data(
            Namespace='EBS/Migration',
            MetricData=[
                {'MetricName': 'VolumesCompleted', 'Value': volumes_migrated, 'Unit': 'Count'},
                {'MetricName': 'MonthlySavings', 'Value': total_savings, 'Unit': 'None'},
                {'MetricName': 'SuccessRate', 'Value': success_rate, 'Unit': 'Percent'}
            ]
        )
        logging.info(f"Published metrics: {volumes_migrated} volumes, ${total_savings:.2f} savings, {success_rate:.1f}% success")
    except Exception as e:
        logging.warning(f"Failed to publish metrics: {e}")

logger = logging.getLogger()
logger.setLevel(logging.INFO)

class MigrationOrchestrator:
    def __init__(self, region: str = None):
        self.region = region or os.environ.get('AWS_REGION', 'us-east-1')
        self.ec2_client = boto3.client('ec2', region_name=region)
        self.sns_client = boto3.client('sns', region_name=region)
        self.s3_client = boto3.client('s3')
        
        # Configuration from environment or defaults
        self.safe_mode = os.environ.get('SAFE_MODE', 'true').lower() == 'true'
        self.sns_topic = os.environ.get('SNS_TOPIC_ARN', '')
        self.s3_bucket = os.environ.get('S3_LOG_BUCKET', '')

    def calculate_gp3_specs(self, gp2_size: int, gp2_iops: int) -> Tuple[int, int]:
        """Calculate optimal GP3 IOPS and throughput (from original script logic)"""
        # GP2 baseline IOPS calculation (3 IOPS per GB, min 100, max 16000)
        gp2_baseline_iops = max(100, min(16000, gp2_size * 3))
        
        # GP3 IOPS: Match GP2 baseline but minimum 3000 for GP3
        if gp2_baseline_iops < 3000:
            new_iops = 3000  # GP3 minimum
        else:
            new_iops = gp2_baseline_iops  # Match GP2 performance
            
        # GP3 Throughput calculation (from original proven formula)
        if gp2_size <= 334:
            new_throughput = max(125, int(gp2_size * 0.75))
        else:
            new_throughput = 250  # Maximum GP2 throughput
            
        return new_iops, new_throughput

    def check_cooldown_period(self, volume_id: str) -> bool:
        """Check 6-hour cooldown period (from original script)"""
        try:
            response = self.ec2_client.describe_volumes_modifications(
                VolumeIds=[volume_id]
            )
            
            if not response['VolumesModifications']:
                return True  # No previous modifications - ready for migration
                
            latest_mod = response['VolumesModifications'][-1]
            if latest_mod['ModificationState'] in ['modifying', 'optimizing']:
                return False  # Currently being modified
                
            # Check 6-hour cooldown
            start_time = latest_mod['StartTime']
            if start_time.tzinfo is None:
                start_time = start_time.replace(tzinfo=timezone.utc)
                
            now = datetime.now(timezone.utc)
            hours_since = (now - start_time).total_seconds() / 3600
            
            return hours_since >= 6
            
        except self.ec2_client.exceptions.ClientError as e:
            if e.response['Error']['Code'] == 'InvalidVolumeModification.NotFound':
                return True  # No modifications found
            logger.warning("Cooldown check failed for %s: %s", volume_id, str(e))
            return True
        except Exception as e:
            logger.warning("Cooldown check failed for %s: %s", volume_id, str(e))
            return True

    def validate_volume_state(self, volume: Dict) -> Tuple[bool, str]:
        """Validate volume can be migrated (from original script validation)"""
        volume_id = volume['VolumeId']
        state = volume['State']
        volume_type = volume['VolumeType']
        
        # Check volume type
        if volume_type != 'gp2':
            return False, f"Volume {volume_id} is not GP2 (current: {volume_type})"
        
        # Check volume state
        if state not in ['available', 'in-use']:
            return False, f"Volume {volume_id} in unsupported state: {state}"
        
        # Check cooldown period
        if not self.check_cooldown_period(volume_id):
            return False, f"Volume {volume_id} within 6-hour cooldown period"
        
        return True, "Volume ready for migration"

    def migrate_single_volume(self, volume: Dict, dry_run: bool = False, job_id: str = None) -> Dict:
        """Migrate a single volume from GP2 to GP3 (from original script logic)"""
        volume_id = volume['VolumeId']
        size = volume['Size']
        current_iops = volume.get('Iops', max(100, min(16000, size * 3)))
        
        # Validate volume can be migrated
        can_migrate, reason = self.validate_volume_state(volume)
        if not can_migrate:
            return {
                'volume_id': volume_id,
                'status': 'skipped',
                'reason': reason,
                'timestamp': datetime.utcnow().isoformat()
            }
        
        # Calculate optimal GP3 settings
        new_iops, new_throughput = self.calculate_gp3_specs(size, current_iops)
        
        if dry_run:
            return {
                'volume_id': volume_id,
                'status': 'dry_run',
                'current_type': 'gp2',
                'target_type': 'gp3',
                'size_gb': size,
                'current_iops': current_iops,
                'new_iops': new_iops,
                'new_throughput_mbps': new_throughput,
                'timestamp': datetime.utcnow().isoformat()
            }
        
        # Perform actual migration
        try:
            logger.info(f"Migrating volume: {size} GB, {new_iops} IOPS, {new_throughput} MiB/s")
            
            # Modify volume to GP3
            modify_response = self.ec2_client.modify_volume(
                VolumeId=volume_id,
                VolumeType='gp3',
                Iops=new_iops,
                Throughput=new_throughput
            )
            
            modification_start = modify_response['VolumeModification']['StartTime'].isoformat()
            
            # Add migration tags
            tags = [
                {'Key': 'MigratedToGP3', 'Value': 'true'},
                {'Key': 'MigrationDate', 'Value': datetime.utcnow().isoformat()},
                {'Key': 'MigrationSource', 'Value': 'lambda-orchestrator'},
                {'Key': 'OriginalType', 'Value': 'gp2'},
                {'Key': 'ModificationStartTime', 'Value': modification_start}
            ]
            if job_id:
                tags.append({'Key': 'MigrationJobId', 'Value': job_id})
            
            self.ec2_client.create_tags(
                Resources=[volume_id],
                Tags=tags
            )
            
            # Safe mode delay (from enterprise script)
            if self.safe_mode:
                time.sleep(2)
            
            return {
                'volume_id': volume_id,
                'status': 'migrated',
                'modification_start_time': modification_start,
                'size_gb': size,
                'current_iops': current_iops,
                'new_iops': new_iops,
                'new_throughput_mbps': new_throughput,
                'timestamp': datetime.utcnow().isoformat()
            }
            
        except Exception as e:
            logger.error(f"Migration failed for {volume_id}: {e}")
            return {
                'volume_id': volume_id,
                'status': 'failed',
                'error': str(e),
                'timestamp': datetime.utcnow().isoformat()
            }

    def check_and_mark_volume_processing(self, volume_id: str, job_id: str = None) -> bool:
        """Check if volume is already being processed and mark it if not"""
        try:
            dynamodb = boto3.resource('dynamodb', region_name=os.environ.get('AWS_REGION', 'us-east-1'))
            state_table = dynamodb.Table(os.environ.get('PROCESSING_STATE_TABLE', 'ebs-volume-processing-state'))
            
            # Try to put item with condition that it doesn't exist
            import time
            ttl = int(time.time()) + 7200  # 2 hour TTL
            
            state_table.put_item(
                Item={
                    'volume_id': volume_id,
                    'status': 'processing',
                    'job_id': job_id or 'unknown',
                    'timestamp': datetime.utcnow().isoformat(),
                    'ttl': ttl
                },
                ConditionExpression='attribute_not_exists(volume_id)'
            )
            return True  # Successfully marked as processing
        except dynamodb.meta.client.exceptions.ConditionalCheckFailedException:
            return False  # Already being processed
        except Exception as e:
            logger.warning(f"Failed to check volume state for {volume_id}: {e}")
            return True  # Assume OK if state check fails

    def migrate_volumes_batch(self, volumes: List[Dict], dry_run: bool = False, 
                            batch_size: int = 10, job_id: str = None) -> Dict:
        """Migrate volumes in batches with throttling and state tracking"""
        
        results = {
            'migrated': [],
            'skipped': [],
            'failed': [],
            'dry_run': []
        }
        
        # Pre-filter volumes to remove already processed ones
        available_volumes = []
        for volume in volumes:
            volume_id = volume['VolumeId']
            if dry_run or self.check_and_mark_volume_processing(volume_id, job_id):
                available_volumes.append(volume)
            else:
                # Volume already being processed by another batch
                results['skipped'].append({
                    'volume_id': volume_id,
                    'status': 'skipped',
                    'reason': 'Already being processed by another batch',
                    'timestamp': datetime.utcnow().isoformat()
                })
        
        total_volumes = len(available_volumes)
        processed = 0
        
        logger.info(f"Processing {total_volumes} available volumes (filtered from {len(volumes)} total)")
        
        # Process available volumes in batches
        for i in range(0, total_volumes, batch_size):
            batch = available_volumes[i:i + batch_size]
            
            logger.info(f"Processing batch {i//batch_size + 1}: volumes {i+1}-{min(i+batch_size, total_volumes)}")
            
            with ThreadPoolExecutor(max_workers=10) as executor:
                futures = {executor.submit(self.migrate_single_volume, volume, dry_run, job_id): volume for volume in batch}
                
                for future in as_completed(futures):
                    result = future.result()
                    
                    status = result['status']
                    if status == 'migrated':
                        results['migrated'].append(result)
                    elif status == 'skipped':
                        results['skipped'].append(result)
                    elif status == 'failed':
                        results['failed'].append(result)
                    elif status == 'dry_run':
                        results['dry_run'].append(result)
                    
                    processed += 1
                    
                    if processed % 10 == 0 or processed == total_volumes:
                        logger.info(f"Progress: {processed}/{total_volumes} volumes processed")
            
            # Batch delay for API throttling (from enterprise script safe mode)
            if self.safe_mode and i + batch_size < total_volumes:
                time.sleep(5)
        
        # Calculate summary statistics
        summary = {
            'total_volumes': total_volumes,
            'migrated_count': len(results['migrated']),
            'skipped_count': len(results['skipped']),
            'failed_count': len(results['failed']),
            'dry_run_count': len(results['dry_run']),
            'success_rate': (len(results['migrated']) / total_volumes * 100) if total_volumes > 0 else 0
        }
        
        # Log detailed results for debugging
        logger.info(f"Migration completed - Migrated: {len(results['migrated'])}, Skipped: {len(results['skipped'])}, Failed: {len(results['failed'])}")
        if results['skipped']:
            logger.info(f"Skipped volumes: {json.dumps(results['skipped'], default=str)}")
        if results['failed']:
            logger.info(f"Failed volumes: {json.dumps(results['failed'], default=str)}")
        
        # Generate failures CSV if there are failures (non-breaking)
        failures_csv_path = None
        if results['failed'] and not dry_run:
            try:
                failures_csv_path = self.write_failures_csv(results['failed'], job_id)
            except Exception as e:
                logger.error(f"Failed to generate failures CSV: {e}")
        
        return {
            'summary': summary,
            'region': self.region,
            'timestamp': datetime.utcnow().isoformat(),
            'failures_csv': failures_csv_path
        }

    def send_notification(self, migration_result: Dict):
        """Send SNS notification (from enterprise script SNS integration)"""
        if not self.sns_topic:
            return
        
        try:
            summary = migration_result['summary']
            
            message = f"""EBS GP2→GP3 Migration Completed
            
Region: {migration_result['region']}
Total Volumes: {summary['total_volumes']}
Migrated: {summary['migrated_count']}
Skipped: {summary['skipped_count']}
Failed: {summary['failed_count']}
Success Rate: {summary['success_rate']:.1f}%

Timestamp: {migration_result['timestamp']}
"""
            
            self.sns_client.publish(
                TopicArn=self.sns_topic,
                Subject=f"EBS Migration Summary - {migration_result['region']}",
                Message=message
            )
            
            logger.info(f"Notification sent to {self.sns_topic}")
            
        except Exception as e:
            logger.warning("Failed to send notification: {e}")

    def write_failures_csv(self, failed_volumes: List[Dict], job_id: str = None) -> Optional[str]:
        """Write failures to CSV in S3 for detailed error reporting"""
        if not self.s3_bucket or not failed_volumes:
            return None
        
        try:
            from io import StringIO
            
            csv_buffer = StringIO()
            writer = csv.writer(csv_buffer)
            writer.writerow(['VolumeId', 'Region', 'ErrorCode', 'ErrorMessage', 'Timestamp'])
            
            for failure in failed_volumes:
                volume_id = failure.get('volume_id', 'unknown')
                error_msg = failure.get('error', 'Unknown error')
                timestamp = failure.get('timestamp', datetime.utcnow().isoformat())
                
                # Extract error code from error message if possible
                error_code = 'Unknown'
                if 'VolumeLimitExceeded' in error_msg:
                    error_code = 'VolumeLimitExceeded'
                elif 'InvalidVolume' in error_msg:
                    error_code = 'InvalidVolume'
                elif 'UnauthorizedOperation' in error_msg:
                    error_code = 'UnauthorizedOperation'
                elif 'cooldown' in error_msg.lower():
                    error_code = 'CooldownPeriod'
                
                writer.writerow([volume_id, self.region, error_code, error_msg, timestamp])
            
            # Upload to S3
            timestamp_str = datetime.utcnow().strftime('%Y%m%d-%H%M%S')
            key = f"ebs-migrations/{job_id or timestamp_str}/failures.csv"
            
            self.s3_client.put_object(
                Bucket=self.s3_bucket,
                Key=key,
                Body=csv_buffer.getvalue(),
                ContentType='text/csv'
            )
            
            s3_path = f"s3://{self.s3_bucket}/{key}"
            logger.info(f"Failures CSV uploaded: {s3_path}")
            return s3_path
            
        except Exception as e:
            logger.error(f"Failed to write failures CSV: {e}")
            return None

    def upload_logs(self, migration_result: Dict, job_id: str = None):
        """Upload migration logs to S3 (from enterprise script S3 integration)"""
        if not self.s3_bucket:
            return
        
        try:
            timestamp = datetime.utcnow().strftime('%Y%m%d-%H%M%S')
            key = f"ebs-migrations/{timestamp}/{self.region}-migration-result.json"
            
            self.s3_client.put_object(
                Bucket=self.s3_bucket,
                Key=key,
                Body=json.dumps(migration_result, indent=2, default=str),
                ContentType='application/json'
            )
            
            logger.info(f"Migration logs uploaded to s3://{self.s3_bucket}/{key}")
            
            # Also upload with job_id-based key for aggregation (if job_id provided)
            if job_id:
                job_key = f"ebs-migrations/{job_id}/{self.region}-migration-result.json"
                self.s3_client.put_object(
                    Bucket=self.s3_bucket,
                    Key=job_key,
                    Body=json.dumps(migration_result, indent=2, default=str),
                    ContentType='application/json'
                )
                logger.info(f"Migration results also uploaded for job aggregation: s3://{self.s3_bucket}/{job_key}")
            
        except Exception as e:
            logger.warning(f"Failed to upload logs: {e}")


def lambda_handler(event, context):
    """Lambda handler for migration orchestration requests"""
    try:
        # Parse input parameters
        region = event.get('region', os.environ.get('AWS_REGION', 'us-east-1'))
        volumes = event.get('volumes', [])
        volume_ids = event.get('volume_ids', [])
        dry_run = event.get('dry_run', False)
        batch_size = event.get('batch_size', 10)
        tag_filters = event.get('tag_filters', [])
        skip_root = event.get('skip_root', False)
        
        orchestrator = MigrationOrchestrator(region)
        
        # Initialize DynamoDB for job tracking
        job_id = event.get('job_id')
        dynamodb = None
        jobs_table = None
        try:
            # DynamoDB table is in the deployment region regardless of volume region
            dynamodb = boto3.resource('dynamodb', region_name=os.environ.get('AWS_REGION', 'us-east-1'))
            jobs_table = dynamodb.Table(os.environ.get('JOBS_TABLE', 'ebs-migration-jobs'))
        except Exception as e:
            logger.warning(f"DynamoDB not available: {e}")
        
        # Get volumes if not provided
        if not volumes and volume_ids:
            # Get specific volumes by ID - Handle large volume lists
            volumes = []
            logger.info(f"Retrieving {len(volume_ids)} volumes by ID")
            # Process in batches of 200 (EC2 API limit)
            for i in range(0, len(volume_ids), 200):
                batch_ids = volume_ids[i:i + 200]
                response = orchestrator.ec2_client.describe_volumes(VolumeIds=batch_ids)
                volumes.extend(response['Volumes'])
            logger.info(f"Retrieved {len(volumes)} volumes from EC2 for migration")
        elif not volumes and not volume_ids:
            # Try to read from per-region cost analysis results (optimized)
            if job_id:
                try:
                    # Read per-region cost analysis
                    s3_key = f"cost-analysis/{job_id}/{region}/results.json"
                    s3_client = boto3.client('s3')
                    bucket = os.environ.get('S3_LOG_BUCKET', '')
                    if bucket:
                        response = s3_client.get_object(Bucket=bucket, Key=s3_key)
                        cost_results = json.loads(response['Body'].read())
                        analyzed_volumes = cost_results.get('volumes', [])
                        
                        logger.info(f"Read {len(analyzed_volumes)} volumes from per-region cost analysis for {region}")
                        
                        # Auto-approve volumes with positive savings
                        if event.get('auto_approve', False):
                            approved_volume_ids = [vol['volume_id'] for vol in analyzed_volumes if vol.get('monthly_savings', 0) > 0]
                            logger.info(f"Auto-approved {len(approved_volume_ids)} volumes with positive savings in {region}")
                            
                            # Get actual volume data from EC2 - Handle large volume lists
                            volumes = []
                            if approved_volume_ids:
                                # Process in batches of 200 (EC2 API limit)
                                for i in range(0, len(approved_volume_ids), 200):
                                    batch_ids = approved_volume_ids[i:i + 200]
                                    response = orchestrator.ec2_client.describe_volumes(VolumeIds=batch_ids)
                                    volumes.extend(response['Volumes'])
                                logger.info(f"Retrieved {len(volumes)} volumes from EC2 for migration")
                        else:
                            # Get all analyzed volume IDs
                            volume_ids = [vol['volume_id'] for vol in analyzed_volumes]
                            if volume_ids:
                                response = orchestrator.ec2_client.describe_volumes(VolumeIds=volume_ids)
                                volumes = response['Volumes']
                            else:
                                volumes = []
                        
                        # Update job status
                        if jobs_table:
                            jobs_table.update_item(
                                Key={'job_id': job_id},
                                UpdateExpression='SET migration_status = :status, migration_started_at = :started',
                                ExpressionAttributeValues={
                                    ':status': 'RUNNING',
                                    ':started': datetime.utcnow().isoformat()
                                }
                            )
                except Exception as e:
                    logger.warning(f"Failed to read per-region cost analysis for {region}: {e}")
                    # Fallback: try reading from old format (full results)
                    try:
                        s3_key = f"cost-analysis/{job_id}/results.json"
                        response = s3_client.get_object(Bucket=bucket, Key=s3_key)
                        cost_results = json.loads(response['Body'].read())
                        analyzed_volumes = cost_results.get('volumes', [])
                        # Filter for this region
                        analyzed_volumes = [v for v in analyzed_volumes if v.get('region') == region]
                        logger.info(f"Fallback: Read {len(analyzed_volumes)} volumes from full cost analysis for {region}")
                        
                        if event.get('auto_approve', False):
                            approved_volume_ids = [vol['volume_id'] for vol in analyzed_volumes if vol.get('monthly_savings', 0) > 0]
                            if approved_volume_ids:
                                for i in range(0, len(approved_volume_ids), 200):
                                    batch_ids = approved_volume_ids[i:i + 200]
                                    response = orchestrator.ec2_client.describe_volumes(VolumeIds=batch_ids)
                                    volumes.extend(response['Volumes'])
                    except Exception as e2:
                        logger.error(f"Fallback also failed: {e2}")
                        volumes = []
            
            # Fallback: discover volumes using integrated discoverer logic
            if not volumes:
                try:
                    from volume_discoverer import VolumeDiscoverer
                    discoverer = VolumeDiscoverer()
                    discovery_result = discoverer.discover_volumes_in_region(
                        region, tag_filters, skip_root
                    )
                    volumes = discovery_result['volumes']
                except ImportError:
                    # Final fallback: discover GP2 volumes directly
                    filters = [{'Name': 'volume-type', 'Values': ['gp2']}]
                    if tag_filters:
                        for tf in tag_filters:
                            filters.append({
                                'Name': f'tag:{tf["key"]}',
                                'Values': [tf['value']]
                            })
                    
                    response = orchestrator.ec2_client.describe_volumes(Filters=filters)
                    volumes = response['Volumes']
        
        # Filter only GP2 volumes
        gp2_volumes = [vol for vol in volumes if vol['VolumeType'] == 'gp2']
        
        if not gp2_volumes:
            return {
                'statusCode': 200,
                'body': json.dumps({
                    'message': 'No GP2 volumes found for migration',
                    'region': region
                })
            }
        
        logger.info(f"Starting migration of {len(gp2_volumes)} GP2 volumes in {region}")
        logger.info(f"Volume IDs to migrate: {[vol['VolumeId'] for vol in gp2_volumes[:5]]}{'...' if len(gp2_volumes) > 5 else ''}")
        
        # Perform migration with job_id for state tracking
        migration_result = orchestrator.migrate_volumes_batch(
            gp2_volumes, dry_run, batch_size, job_id
        )
        
        # Update job status in DynamoDB
        if jobs_table and job_id:
            try:
                summary = migration_result['summary']
                jobs_table.update_item(
                    Key={'job_id': job_id},
                    UpdateExpression='ADD migrated_count :migrated, failed_count :failed, skipped_count :skipped SET migration_status = :status, migration_completed_at = :completed',
                    ExpressionAttributeValues={
                        ':status': 'COMPLETED',
                        ':completed': datetime.utcnow().isoformat(),
                        ':migrated': summary['migrated_count'],
                        ':failed': summary['failed_count'],
                        ':skipped': summary['skipped_count']
                    }
                )
            except Exception as e:
                logger.warning(f"Failed to update job status: {e}")
        
        # Upload logs but DON'T send notifications (workflow orchestrator handles notifications)
        if not dry_run:
            # Only upload logs - notifications handled by workflow orchestrator
            orchestrator.upload_logs(migration_result, job_id)
            
            # Publish business metrics to CloudWatch
            summary = migration_result['summary']
            # Calculate estimated savings (simplified: $2 per volume per month)
            estimated_savings = summary['migrated_count'] * 2.0
            publish_migration_metrics(
                summary['migrated_count'], 
                estimated_savings,
                summary['success_rate']
            )
        
        return {
            'statusCode': 200,
            'body': json.dumps(migration_result, default=str)
        }
        
    except Exception as e:
        logger.error(f"Migration orchestration failed: {str(e)}")
        return {
            'statusCode': 500,
            'body': json.dumps({
                'error': str(e),
                'timestamp': datetime.utcnow().isoformat()
            })
        }