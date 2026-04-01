#!/usr/bin/env python3
"""
EBS Migration Shared Library
Consolidates common functionality from all Lambda functions to eliminate duplication
Incorporates lessons learned from Phase 1-3 testing
"""

import json
import boto3
import logging
import os
from decimal import Decimal, ROUND_HALF_UP
from typing import Dict, List, Optional, Tuple
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed
import time

logger = logging.getLogger()
logger.setLevel(logging.INFO)

class EBSMigrationShared:
    """Core shared functionality for EBS GP2→GP3 migration"""
    
    def __init__(self, region: str = None):
        self.region = region or os.environ.get('AWS_REGION', 'us-east-1')
        self.logger = logger
        self.ec2_client = boto3.client('ec2', region_name=region)
        self.pricing_client = boto3.client('pricing', region_name='us-east-1')  # Pricing API only in us-east-1
        self.service_quotas_client = boto3.client('service-quotas', region_name=region)
        
        # Service quota codes from Blog 1
        self.QUOTA_CODES = {
            'gp2_storage': 'L-D18FCD1D',
            'gp3_storage': 'L-7A658B76', 
            'gp2_storage_mod': 'L-F06E64A8',
            'gp3_storage_mod': 'L-59C8FC87'
        }

    def get_enabled_regions(self) -> List[str]:
        """Get all enabled AWS regions"""
        try:
            response = self.ec2_client.describe_regions(
                Filters=[
                    {'Name': 'opt-in-status', 'Values': ['opt-in-not-required', 'opted-in']}
                ]
            )
            return sorted([region['RegionName'] for region in response['Regions']])
        except Exception as e:
            logger.error(f"Failed to get regions: {e}")
            return [os.environ.get('AWS_REGION', 'us-east-1')]  # Fallback

    def build_volume_filters(self, tag_filters: List[Dict[str, str]] = None) -> List[Dict]:
        """Build AWS filters for volume discovery"""
        filters = [{'Name': 'volume-type', 'Values': ['gp2']}]
        
        if tag_filters:
            for tag_filter in tag_filters:
                filters.append({
                    'Name': f'tag:{tag_filter["key"]}',
                    'Values': [tag_filter['value']]
                })
        
        return filters

    def calculate_gp3_specs(self, gp2_size: int, gp2_iops: int = None) -> Tuple[int, int]:
        """Calculate optimal GP3 IOPS and throughput (consolidated from all functions)"""
        # GP2 baseline IOPS calculation (3 IOPS per GB, min 100, max 16000)
        if gp2_iops is None:
            gp2_baseline_iops = max(100, min(16000, gp2_size * 3))
        else:
            gp2_baseline_iops = gp2_iops
        
        # GP3 IOPS: Match GP2 baseline but minimum 3000 for GP3
        if gp2_baseline_iops < 3000:
            new_iops = 3000  # GP3 minimum
        else:
            new_iops = min(gp2_baseline_iops, 16000)  # GP3 maximum
            
        # GP3 Throughput calculation (from proven formula)
        if gp2_size <= 334:
            new_throughput = max(125, int(gp2_size * 0.75))
        else:
            new_throughput = 250  # Maximum GP2 throughput
            
        return new_iops, new_throughput

    def check_cooldown_period(self, volume_id: str, region: str = None) -> bool:
        """Check 6-hour cooldown period (enhanced with retry logic)"""
        max_retries = 3
        retry_delay = 1
        
        # Use regional client if region specified
        ec2_client = boto3.client('ec2', region_name=region) if region else self.ec2_client
        
        for attempt in range(max_retries):
            try:
                response = ec2_client.describe_volumes_modifications(
                    VolumeIds=[volume_id]
                )
                
                if not response['VolumesModifications']:
                    return True  # No previous modifications
                    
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
                error_code = e.response['Error']['Code']
                if error_code == 'InvalidVolumeModification.NotFound':
                    return True  # No modifications found
                elif error_code in ['UnauthorizedOperation', 'AccessDenied']:
                    logger.error("Access denied checking volume %s: %s", volume_id, str(e))
                    return False  # Fail safe - don't assume ready if no access
                elif attempt < max_retries - 1:
                    time.sleep(retry_delay * (2 ** attempt))  # Exponential backoff
                    continue
                else:
                    logger.warning("Cooldown check failed for %s: %s", volume_id, str(e))
                    return False  # Fail safe
            except Exception as e:
                logger.warning(f"Cooldown check failed for {volume_id}: {e}")
                return True

    def get_service_quota(self, quota_code: str) -> float:
        """Get service quota value with enhanced error handling"""
        try:
            response = self.service_quotas_client.get_service_quota(
                ServiceCode='ebs',
                QuotaCode=quota_code
            )
            return float(response['Quota']['Value'])
        except Exception as e:
            logger.warning(f"Failed to get quota {quota_code}: {e}")
            # Return default quotas based on AWS documentation
            defaults = {
                'L-D18FCD1D': 20480,  # GP2 storage (TiB)
                'L-7A658B76': 20480,  # GP3 storage (TiB)
                'L-F06E64A8': 1024,   # GP2 storage modifications (TiB)
                'L-59C8FC87': 1024    # GP3 storage modifications (TiB)
            }
            return defaults.get(quota_code, 0.0)

    def get_current_usage(self, volume_type: str, metric: str) -> float:
        """Get current EBS usage with retry logic"""
        max_retries = 3
        retry_delay = 1
        
        for attempt in range(max_retries):
            try:
                volumes = self.ec2_client.describe_volumes(
                    Filters=[{'Name': 'volume-type', 'Values': [volume_type]}]
                )
                
                if metric == 'storage':
                    return sum(vol['Size'] for vol in volumes['Volumes'])
                elif metric == 'iops':
                    return sum(vol.get('Iops', 0) for vol in volumes['Volumes'])
                
            except Exception as e:
                if attempt < max_retries - 1:
                    time.sleep(retry_delay * (2 ** attempt))
                    continue
                else:
                    logger.error(f"Failed to get {volume_type} {metric} usage: {e}")
                    return 0.0

    def get_pricing_data(self, region_code: str) -> Dict[str, Optional[Decimal]]:
        """Get GP2/GP3 pricing with enhanced error handling and caching"""
        pricing = {
            'gp2_storage': None,
            'gp3_storage': None, 
            'gp3_iops': None,
            'gp3_throughput': None
        }
        
        max_retries = 3
        retry_delay = 2
        
        for attempt in range(max_retries):
            try:
                # GP2 storage pricing
                gp2_response = self.pricing_client.get_products(
                    ServiceCode='AmazonEC2',
                    Filters=[
                        {'Type': 'TERM_MATCH', 'Field': 'productFamily', 'Value': 'Storage'},
                        {'Type': 'TERM_MATCH', 'Field': 'regionCode', 'Value': region_code},
                        {'Type': 'TERM_MATCH', 'Field': 'volumeApiName', 'Value': 'gp2'}
                    ],
                    MaxResults=1
                )
                
                if gp2_response['PriceList']:
                    price_data = json.loads(gp2_response['PriceList'][0])
                    on_demand = list(price_data['terms']['OnDemand'].values())[0]
                    price_dim = list(on_demand['priceDimensions'].values())[0]
                    pricing['gp2_storage'] = Decimal(price_dim['pricePerUnit']['USD'])

                # GP3 pricing
                gp3_response = self.pricing_client.get_products(
                    ServiceCode='AmazonEC2',
                    Filters=[
                        {'Type': 'TERM_MATCH', 'Field': 'productFamily', 'Value': 'Storage'},
                        {'Type': 'TERM_MATCH', 'Field': 'regionCode', 'Value': region_code},
                        {'Type': 'TERM_MATCH', 'Field': 'volumeApiName', 'Value': 'gp3'}
                    ]
                )
                
                for price_item in gp3_response['PriceList']:
                    price_data = json.loads(price_item)
                    usage_type = price_data['product']['attributes'].get('usagetype', '')
                    
                    if 'VolumeUsage' in usage_type:
                        on_demand = list(price_data['terms']['OnDemand'].values())[0]
                        price_dim = list(on_demand['priceDimensions'].values())[0]
                        pricing['gp3_storage'] = Decimal(price_dim['pricePerUnit']['USD'])
                    elif 'VolumeP-IOPS' in usage_type:
                        on_demand = list(price_data['terms']['OnDemand'].values())[0]
                        price_dim = list(on_demand['priceDimensions'].values())[0]
                        pricing['gp3_iops'] = Decimal(price_dim['pricePerUnit']['USD'])
                    elif 'VolumeP-Throughput' in usage_type:
                        on_demand = list(price_data['terms']['OnDemand'].values())[0]
                        price_dim = list(on_demand['priceDimensions'].values())[0]
                        pricing['gp3_throughput'] = Decimal(price_dim['pricePerUnit']['USD'])

                # Fallback calculations if IOPS/throughput pricing not found
                if pricing['gp3_storage'] and not pricing['gp3_iops']:
                    pricing['gp3_iops'] = (pricing['gp3_storage'] * Decimal('0.0625')).quantize(Decimal('0.000001'))
                
                if pricing['gp3_storage'] and not pricing['gp3_throughput']:
                    pricing['gp3_throughput'] = (pricing['gp3_storage'] * Decimal('0.5')).quantize(Decimal('0.000001'))

                break  # Success, exit retry loop
                
            except Exception as e:
                if attempt < max_retries - 1:
                    logger.warning(f"Pricing API attempt {attempt + 1} failed: {e}")
                    time.sleep(retry_delay * (2 ** attempt))
                    continue
                else:
                    logger.error(f"Failed to get pricing for {region_code}: {e}")
                    break
            
        return pricing

    def validate_regional_quotas(self, migration_volumes: List[Dict]) -> Dict:
        """Validate service quotas before migration (enhanced from Blog 1)"""
        # Get current quotas
        quotas = {code: self.get_service_quota(quota_code) for code, quota_code in self.QUOTA_CODES.items()}
        
        # Get current usage
        gp2_current_storage = self.get_current_usage('gp2', 'storage')
        gp3_current_storage = self.get_current_usage('gp3', 'storage')
        
        # Get modification usage
        try:
            modifications = self.ec2_client.describe_volumes_modifications(
                Filters=[
                    {'Name': 'modification-state', 'Values': ['modifying']},
                ]
            )
            gp2_modifying_storage = sum(
                mod.get('TargetSize', 0) for mod in modifications['VolumesModifications']
                if mod.get('TargetVolumeType') == 'gp2'
            )
            gp3_modifying_storage = sum(
                mod.get('TargetSize', 0) for mod in modifications['VolumesModifications']
                if mod.get('TargetVolumeType') == 'gp3'
            )
        except Exception:
            gp2_modifying_storage = 0
            gp3_modifying_storage = 0
        
        # Convert GB to TiB for quota comparison
        gp2_current_tib = gp2_current_storage / 1024
        gp3_current_tib = gp3_current_storage / 1024
        gp2_modifying_tib = gp2_modifying_storage / 1024
        gp3_modifying_tib = gp3_modifying_storage / 1024
        
        # Calculate migration requirements
        migration_size_gb = sum(vol['Size'] for vol in migration_volumes)
        migration_size_tib = migration_size_gb / 1024
        
        # Validation checks
        validation_results = {
            'quota_ok': True,
            'warnings': [],
            'region': self.region,
            'quotas': quotas,
            'current_usage': {
                'gp2_storage_tib': gp2_current_tib,
                'gp3_storage_tib': gp3_current_tib,
                'gp2_modifying_tib': gp2_modifying_tib,
                'gp3_modifying_tib': gp3_modifying_tib
            },
            'migration_requirements': {
                'storage_tib': migration_size_tib,
                'storage_gb': migration_size_gb,
                'volume_count': len(migration_volumes)
            }
        }
        
        # Check GP3 storage limit after migration
        gp3_total_after = gp3_current_tib + migration_size_tib
        if quotas['gp3_storage'] > 0 and gp3_total_after > quotas['gp3_storage']:
            validation_results['quota_ok'] = False
            validation_results['warnings'].append(
                f"GP3 storage limit exceeded: {gp3_total_after:.2f} TiB > {quotas['gp3_storage']:.0f} TiB"
            )
        
        # Check GP3 modification quota
        gp3_available_mod = quotas['gp3_storage_mod'] - gp3_modifying_tib
        if quotas['gp3_storage_mod'] > 0 and migration_size_tib > gp3_available_mod:
            validation_results['quota_ok'] = False
            validation_results['warnings'].append(
                f"Insufficient GP3 modification quota: need {migration_size_tib:.2f} TiB, available {gp3_available_mod:.2f} TiB"
            )
        
        return validation_results

    def is_root_device(self, volume: Dict, skip_root: bool = False) -> bool:
        """Check if volume is likely a root device"""
        if not skip_root:
            return False
            
        attachments = volume.get('Attachments', [])
        if not attachments:
            return False
            
        device = attachments[0].get('Device', '')
        return device in ['/dev/xvda', '/dev/sda', '/dev/sda1']

    def discover_volumes_in_region(self, region: str, tag_filters: List[Dict[str, str]] = None, 
                                 skip_root: bool = False, use_ssm: bool = False) -> Dict:
        """Discover GP2 volumes in a single region (consolidated from volume-discoverer)"""
        try:
            ec2_regional = boto3.client('ec2', region_name=region)
            
            if use_ssm:
                return self._discover_via_ssm(region, tag_filters, skip_root)
            
            # Direct EC2 discovery with pagination
            filters = self.build_volume_filters(tag_filters)
            
            volumes = []
            paginator = ec2_regional.get_paginator('describe_volumes')
            for page in paginator.paginate(Filters=filters):
                volumes.extend(page['Volumes'])
            
            # Filter out root devices if requested
            if skip_root:
                volumes = [vol for vol in volumes if not self.is_root_device(vol, skip_root)]
            
            # Add region to volumes (minimal enrichment for speed)
            for volume in volumes:
                volume['Region'] = region
            
            return {
                'region': region,
                'volumes': volumes,
                'total_count': len(volumes),
                'total_size_gb': sum(vol['Size'] for vol in volumes),
                'status': 'success'
            }
            
        except Exception as e:
            logger.error(f"Failed to discover volumes in {region}: {e}")
            return {
                'region': region,
                'volumes': [],
                'total_count': 0,
                'total_size_gb': 0,
                'status': 'error',
                'error': str(e)
            }

    def _discover_via_ssm(self, region: str, tag_filters: List[Dict[str, str]] = None, 
                         skip_root: bool = False) -> Dict:
        """SSM-based discovery for limited IAM environments"""
        try:
            ec2_regional = boto3.client('ec2', region_name=region)
            ssm_regional = boto3.client('ssm', region_name=region)
            
            # Get instances via SSM
            ssm_response = ssm_regional.describe_instance_information()
            instance_ids = [inst['InstanceId'] for inst in ssm_response['InstanceInformationList']]
            
            if not instance_ids:
                # Fallback to direct EC2 if no SSM instances
                filters = self.build_volume_filters(tag_filters)
                response = ec2_regional.describe_volumes(Filters=filters)
                volumes = response['Volumes']
            else:
                # Discover volumes attached to SSM instances
                all_volumes = []
                for instance_id in instance_ids:
                    try:
                        response = ec2_regional.describe_volumes(
                            Filters=[
                                {'Name': 'attachment.instance-id', 'Values': [instance_id]},
                                {'Name': 'volume-type', 'Values': ['gp2']}
                            ]
                        )
                        all_volumes.extend(response['Volumes'])
                    except Exception:
                        continue
                
                # Remove duplicates
                seen_volumes = set()
                volumes = []
                for vol in all_volumes:
                    if vol['VolumeId'] not in seen_volumes:
                        volumes.append(vol)
                        seen_volumes.add(vol['VolumeId'])
            
            # Apply tag filters if specified
            if tag_filters:
                filtered_volumes = []
                for volume in volumes:
                    tags = {tag['Key']: tag['Value'] for tag in volume.get('Tags', [])}
                    match = all(
                        tags.get(tf['key']) == tf['value'] 
                        for tf in tag_filters
                    )
                    if match:
                        filtered_volumes.append(volume)
                volumes = filtered_volumes
            
            # Filter root devices
            if skip_root:
                volumes = [vol for vol in volumes if not self.is_root_device(vol, skip_root)]
            
            return {
                'region': region,
                'volumes': volumes,
                'total_count': len(volumes),
                'total_size_gb': sum(vol['Size'] for vol in volumes),
                'status': 'success',
                'discovery_method': 'ssm'
            }
            
        except Exception as e:
            logger.error(f"SSM discovery failed in {region}: {e}")
            return {
                'region': region,
                'volumes': [],
                'total_count': 0,
                'total_size_gb': 0,
                'status': 'error',
                'error': str(e),
                'discovery_method': 'ssm'
            }

    def calculate_volume_cost_analysis(self, volume: Dict, pricing: Dict) -> Dict:
        """Calculate cost analysis for a single volume"""
        size = volume['Size']
        current_iops = volume.get('Iops', max(100, min(16000, size * 3)))
        
        # Calculate GP3 specifications
        new_iops, new_throughput = self.calculate_gp3_specs(size, current_iops)
        
        # Cost calculations
        gp2_monthly_cost = float(pricing['gp2_storage']) * size if pricing['gp2_storage'] else 0
        
        gp3_storage_cost = float(pricing['gp3_storage']) * size if pricing['gp3_storage'] else 0
        gp3_iops_cost = float(pricing['gp3_iops']) * max(0, new_iops - 3000) if pricing['gp3_iops'] else 0
        gp3_throughput_cost = float(pricing['gp3_throughput']) * max(0, new_throughput - 125) if pricing['gp3_throughput'] else 0
        gp3_monthly_cost = gp3_storage_cost + gp3_iops_cost + gp3_throughput_cost
        
        monthly_savings = gp2_monthly_cost - gp3_monthly_cost
        savings_percentage = (monthly_savings / gp2_monthly_cost * 100) if gp2_monthly_cost > 0 else 0
        
        return {
            'volume_id': volume['VolumeId'],
            'region': volume.get('Region', 'unknown'),
            'size_gb': size,
            'current_iops': current_iops,
            'new_iops': new_iops,
            'new_throughput_mbps': new_throughput,
            'gp2_monthly_cost': round(gp2_monthly_cost, 4),
            'gp3_storage_cost': round(gp3_storage_cost, 4),
            'gp3_iops_cost': round(gp3_iops_cost, 4),
            'gp3_throughput_cost': round(gp3_throughput_cost, 4),
            'gp3_monthly_cost': round(gp3_monthly_cost, 4),
            'monthly_savings': round(monthly_savings, 4),
            'savings_percentage': round(savings_percentage, 2)
        }

    def validate_volume_state(self, volume: Dict) -> Tuple[bool, str]:
        """Validate volume can be migrated (enhanced validation)"""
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
        
        # Check for exemption tags
        tags = {tag['Key']: tag['Value'] for tag in volume.get('Tags', [])}
        if tags.get('MigrationExempt', '').lower() == 'true':
            return False, f"Volume {volume_id} has MigrationExempt=true tag"
        
        return True, "Volume ready for migration"

    def send_sns_notification(self, topic_arn: str, subject: str, message: str):
        """Send SNS notification with retry logic"""
        if not topic_arn:
            return
        
        max_retries = 3
        retry_delay = 1
        
        for attempt in range(max_retries):
            try:
                sns_client = boto3.client('sns', region_name=self.region)
                sns_client.publish(
                    TopicArn=topic_arn,
                    Subject=subject,
                    Message=message
                )
                logger.info(f"Notification sent to {topic_arn}")
                break
            except Exception as e:
                if attempt < max_retries - 1:
                    time.sleep(retry_delay * (2 ** attempt))
                    continue
                else:
                    logger.warning(f"Failed to send notification: {str(e)}")

    def upload_to_s3(self, data: Dict, key: str):
        """Upload data to S3 using environment bucket"""
        import os
        bucket = os.environ.get('S3_LOG_BUCKET', 'ebs-migration-logs')
        
        max_retries = 3
        retry_delay = 1
        
        for attempt in range(max_retries):
            try:
                s3_client = boto3.client('s3')
                s3_client.put_object(
                    Bucket=bucket,
                    Key=key,
                    Body=json.dumps(data, indent=2, default=str),
                    ContentType='application/json'
                )
                logger.info(f"Data uploaded to s3://{bucket}/{key}")
                break
            except Exception as e:
                if attempt < max_retries - 1:
                    time.sleep(retry_delay * (2 ** attempt))
                    continue
                else:
                    logger.error(f"Failed to upload to S3 after {max_retries} attempts: {e}")
                    raise e

    def read_from_s3(self, key: str):
        """Read data from S3"""
        import os
        bucket = os.environ.get('S3_LOG_BUCKET', 'ebs-migration-logs')
        
        try:
            s3_client = boto3.client('s3')
            response = s3_client.get_object(Bucket=bucket, Key=key)
            data = json.loads(response['Body'].read())
            return data  # Return full data structure
        except Exception as e:
            logger.error(f"Failed to read from S3: {e}")
            return {}

    def calculate_gp3_savings(self, volume: Dict) -> Dict:
        """Calculate GP3 savings for a volume"""
        region = volume.get('region', self.region)
        pricing = self.get_pricing_data(region)
        return self.calculate_volume_cost_analysis(volume, pricing)

    def upload_to_s3_legacy(self, bucket: str, key: str, data: Dict):
        """Upload data to S3 with retry logic"""
        if not bucket:
            return
        
        max_retries = 3
        retry_delay = 1
        
        for attempt in range(max_retries):
            try:
                s3_client = boto3.client('s3')
                s3_client.put_object(
                    Bucket=bucket,
                    Key=key,
                    Body=json.dumps(data, indent=2, default=str),
                    ContentType='application/json'
                )
                logger.info("Data uploaded to s3://{bucket}/{key}")
                break
            except Exception as e:
                if attempt < max_retries - 1:
                    time.sleep(retry_delay * (2 ** attempt))
                    continue
                else:
                    logger.warning(f"Failed to upload to S3: {e}")

    @staticmethod
    def chunk_list(items: List, chunk_size: int) -> List[List]:
        """Split a list into chunks of specified size for batch processing"""
        chunks = []
        for i in range(0, len(items), chunk_size):
            chunks.append(items[i:i + chunk_size])
        return chunks

    def estimate_processing_time(self, volume_count: int, operation: str = 'migration') -> Dict:
        """Estimate processing time for operations to help with batching decisions"""
        estimates = {
            'discovery': 0.6,      # seconds per volume
            'cost_analysis': 0.2,  # seconds per volume  
            'migration': 180,      # seconds per volume (3 minutes)
            'compliance': 0.1      # seconds per volume
        }
        
        time_per_volume = estimates.get(operation, 60)
        total_time = volume_count * time_per_volume
        
        return {
            'estimated_seconds': total_time,
            'estimated_minutes': round(total_time / 60, 1),
            'recommended_batch_size': max(1, min(100, int(900 / time_per_volume))),  # Keep under 15min Lambda limit
            'requires_batching': total_time > 900  # 15 minutes
        }

# Alias for backward compatibility
EBSMigrationCore = EBSMigrationShared