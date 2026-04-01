#!/usr/bin/env python3

import json
import boto3
import logging
import os
from datetime import datetime, timezone
from decimal import Decimal
from ebs_migration_shared import EBSMigrationShared

logger = logging.getLogger()
logger.setLevel(logging.INFO)

def lambda_handler(event, context):
    """Scalable cost analyzer with S3 streaming, regional processing, and AWS Pricing API"""
    try:
        logger.info(f"Cost analysis started with event: {json.dumps(event, default=str)}")
        
        # Get job metadata from previous step (handle both direct and nested formats)
        job_id = event.get('job_id')
        s3_bucket = event.get('s3_bucket')
        regional_results = event.get('regional_results', [])
        
        # Handle case where data comes from Step Functions with nested structure
        if not job_id and 'discovery_job' in event:
            discovery_job = event['discovery_job']
            job_id = discovery_job.get('job_id')
            s3_bucket = discovery_job.get('s3_bucket')
            regional_results = discovery_job.get('regional_results', [])
        
        if not job_id or not s3_bucket:
            raise ValueError("Missing job_id or s3_bucket from discovery step")
        
        # Initialize DynamoDB for job tracking
        dynamodb = None
        jobs_table = None
        try:
            dynamodb = boto3.resource('dynamodb')
            jobs_table = dynamodb.Table(os.environ.get('JOBS_TABLE', 'ebs-migration-jobs'))
            # Update job status to cost analysis
            jobs_table.update_item(
                Key={'job_id': job_id},
                UpdateExpression='SET analysis_status = :status, analysis_started_at = :started',
                ExpressionAttributeValues={
                    ':status': 'RUNNING',
                    ':started': datetime.now(timezone.utc).isoformat()
                }
            )
        except Exception as e:
            logger.warning(f"DynamoDB not available: {e}")
        
        s3_client = boto3.client('s3')
        
        # Process each region's volumes from S3
        all_cost_analysis = []
        total_gp2_cost = 0
        total_gp3_cost = 0
        total_volumes_processed = 0
        quota_validation = {}
        
        for region_result in regional_results:
            region = region_result['region']
            s3_key = region_result.get('s3_key')
            
            if not s3_key or region_result['count'] == 0:
                continue
            
            try:
                # Read volumes from S3 (streaming, no memory limit)
                response = s3_client.get_object(Bucket=s3_bucket, Key=s3_key)
                volumes_data = json.loads(response['Body'].read())
                
                logger.info(f"Processing {len(volumes_data)} volumes from {region}")
                
                # Analyze costs for this region's volumes with AWS Pricing API
                region_analysis = analyze_region_costs(volumes_data, region)
                all_cost_analysis.extend(region_analysis['volumes'])
                
                total_gp2_cost += region_analysis['total_gp2_cost']
                total_gp3_cost += region_analysis['total_gp3_cost']
                total_volumes_processed += len(volumes_data)
                
                # Validate service quotas for this region
                shared = EBSMigrationShared(region)
                quota_validation[region] = shared.validate_regional_quotas(volumes_data)
                
            except Exception as e:
                logger.error(f"Error processing volumes from {region}: {str(e)}")
                continue
        
        # Calculate overall summary
        total_savings = total_gp2_cost - total_gp3_cost
        savings_percentage = (total_savings / total_gp2_cost * 100) if total_gp2_cost > 0 else 0
        
        summary = {
            'total_volumes': total_volumes_processed,
            'total_gp2_cost_monthly': round(total_gp2_cost, 2),
            'total_gp3_cost_monthly': round(total_gp3_cost, 2),
            'total_savings_monthly': round(total_savings, 2),
            'total_savings_annual': round(total_savings * 12, 2),
            'savings_percentage': round(savings_percentage, 2),
            'pricing_source': 'aws_pricing_api',
            'timestamp': datetime.now(timezone.utc).isoformat()
        }
        
        # Store cost analysis results in S3 - per-region for scalability
        regional_s3_keys = []
        for region_result in regional_results:
            region = region_result['region']
            if region_result['count'] == 0:
                continue
            
            # Get volumes for this region
            region_volumes = [v for v in all_cost_analysis if v.get('region') == region]
            
            if region_volumes:
                # Store per-region cost analysis
                region_key = f"cost-analysis/{job_id}/{region}/results.json"
                s3_client.put_object(
                    Bucket=s3_bucket,
                    Key=region_key,
                    Body=json.dumps({'volumes': region_volumes}, default=str),
                    ContentType='application/json'
                )
                regional_s3_keys.append({'region': region, 's3_key': region_key})
                logger.info(f"Stored cost analysis for {region}: {len(region_volumes)} volumes")
        
        # Store summary (small) in main results file
        cost_analysis_data = {
            'summary': summary,
            'quota_validation': quota_validation,
            'regional_breakdown': calculate_regional_breakdown(all_cost_analysis),
            'regional_s3_keys': regional_s3_keys
        }
        
        s3_client.put_object(
            Bucket=s3_bucket,
            Key=f"cost-analysis/{job_id}/summary.json",
            Body=json.dumps(cost_analysis_data, default=str),
            ContentType='application/json'
        )
        
        # Update job with analysis results
        if jobs_table:
            try:
                jobs_table.update_item(
                    Key={'job_id': job_id},
                    UpdateExpression='SET analysis_status = :status, analysis_s3_key = :s3_key, total_savings = :savings, analysis_completed_at = :completed',
                    ExpressionAttributeValues={
                        ':status': 'COMPLETED',
                        ':s3_key': f"cost-analysis/{job_id}/results.json",
                        ':savings': Decimal(str(summary['total_savings_monthly'])),
                        ':completed': datetime.now(timezone.utc).isoformat()
                    }
                )
            except Exception as e:
                logger.warning(f"Failed to update job status: {e}")
        
        # Return only summary (not full volume data) - stays under 256KB
        result = {
            'job_id': job_id,
            'summary': summary,
            'quota_validation': quota_validation,
            's3_bucket': s3_bucket,
            's3_key': f"cost-analysis/{job_id}/summary.json",
            'regional_s3_keys': regional_s3_keys,
            'total_volumes_analyzed': total_volumes_processed
        }
        
        # Send notification about cost analysis completion
        if total_volumes_processed > 0:
            shared = EBSMigrationShared()
            sns_topic = os.environ.get('SNS_TOPIC_ARN', '')
            if sns_topic:
                subject = "EBS GP2→GP3 Cost Analysis Completed"
                message = f"""Cost Analysis Results:

📊 Volumes Analyzed: {total_volumes_processed}
💰 Current GP2 Cost: ${summary['total_gp2_cost_monthly']}/month
💰 Projected GP3 Cost: ${summary['total_gp3_cost_monthly']}/month
💵 Monthly Savings: ${summary['total_savings_monthly']} ({summary['savings_percentage']}%)
💵 Annual Savings: ${summary['total_savings_monthly'] * 12}

🔍 Job ID: {job_id}
📅 Analysis Time: {summary['timestamp']}

📊 Regional Details: Download CSV reports from S3
📁 S3 Path: s3://{s3_bucket}/ebs-migration-reports/

Next: Run migration workflow to execute the GP2→GP3 migrations."""
                
                try:
                    shared.send_sns_notification(sns_topic, subject, message)
                    logger.info(f"SNS notification sent successfully to {sns_topic}")
                except Exception as e:
                    logger.error(f"Failed to send SNS notification: {str(e)}")
        
        # Publish cost savings metric for dashboard
        if total_volumes_processed > 0:
            try:
                cloudwatch = boto3.client('cloudwatch')
                cloudwatch.put_metric_data(
                    Namespace='EBS/Migration',
                    MetricData=[{
                        'MetricName': 'MonthlySavings',
                        'Value': summary['total_savings_monthly'],
                        'Unit': 'None'
                    }]
                )
            except Exception:
                pass
        
        logger.info(f"Cost analysis completed for {total_volumes_processed} volumes")
        return result
        
    except Exception as e:
        logger.error(f"Cost analysis failed: {str(e)}")
        raise

def analyze_region_costs(volumes, region):
    """Analyze costs for volumes in a specific region using AWS Pricing API"""
    volume_analyses = []
    total_gp2_cost = 0
    total_gp3_cost = 0
    
    # Get pricing for region using shared library
    shared = EBSMigrationShared(region)
    pricing = shared.get_pricing_data(region)
    
    for volume in volumes:
        size_gb = volume['Size']
        current_iops = volume.get('Iops', max(100, min(16000, size_gb * 3)))
        
        # Calculate GP3 specifications using shared library
        new_iops, new_throughput = shared.calculate_gp3_specs(size_gb, current_iops)
        
        # Calculate costs using shared library
        cost_analysis = shared.calculate_volume_cost_analysis(volume, pricing)
        
        volume_analyses.append(cost_analysis)
        total_gp2_cost += cost_analysis['gp2_monthly_cost']
        total_gp3_cost += cost_analysis['gp3_monthly_cost']
    
    return {
        'volumes': volume_analyses,
        'total_gp2_cost': total_gp2_cost,
        'total_gp3_cost': total_gp3_cost
    }

def calculate_regional_breakdown(all_cost_analysis):
    """Calculate regional breakdown for better reporting"""
    regional_breakdown = {}
    
    # Group by region
    for volume in all_cost_analysis:
        region = volume['region']
        if region not in regional_breakdown:
            regional_breakdown[region] = {
                'volume_count': 0,
                'total_gp2_cost': 0,
                'total_gp3_cost': 0,
                'total_savings': 0
            }
        
        regional_breakdown[region]['volume_count'] += 1
        regional_breakdown[region]['total_gp2_cost'] += volume['gp2_monthly_cost']
        regional_breakdown[region]['total_gp3_cost'] += volume['gp3_monthly_cost']
        regional_breakdown[region]['total_savings'] += volume['monthly_savings']
    
    # Calculate percentages
    for region_data in regional_breakdown.values():
        if region_data['total_gp2_cost'] > 0:
            region_data['savings_percentage'] = round(
                (region_data['total_savings'] / region_data['total_gp2_cost'] * 100), 2
            )
        else:
            region_data['savings_percentage'] = 0
        
        # Round values
        region_data['total_gp2_cost'] = round(region_data['total_gp2_cost'], 2)
        region_data['total_gp3_cost'] = round(region_data['total_gp3_cost'], 2)
        region_data['total_savings'] = round(region_data['total_savings'], 2)
    
    return regional_breakdown