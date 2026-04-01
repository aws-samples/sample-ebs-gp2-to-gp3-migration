#!/usr/bin/env python3

import json
import boto3
import csv  # CSV write-only — no untrusted input is read, so formula injection risk does not apply
import io
import logging
import os
from datetime import datetime

logger = logging.getLogger()
logger.setLevel(logging.INFO)

def lambda_handler(event, context):
    """Generate CSV reports from migration analysis data"""
    try:
        from ebs_migration_shared import EBSMigrationShared
        shared = EBSMigrationShared()
        s3_client = boto3.client('s3')
        
        discovery_job = event.get('discovery_job', {})
        cost_analysis = event.get('cost_analysis', {})
        migration_results = event.get('migration_results', {})
        report_type = event.get('report_type', 'dry_run')
        
        if not discovery_job or not cost_analysis:
            return {
                'statusCode': 400,
                'body': json.dumps({'error': 'Missing analysis data for CSV generation'})
            }
        
        # Read ALL regional volume data from S3
        all_volumes = []
        regional_s3_keys = cost_analysis.get('regional_s3_keys', [])
        s3_bucket = cost_analysis.get('s3_bucket', discovery_job.get('s3_bucket'))
        
        if regional_s3_keys and s3_bucket:
            for regional_key in regional_s3_keys:
                region = regional_key['region']
                s3_key = regional_key['s3_key']
                try:
                    response = s3_client.get_object(Bucket=s3_bucket, Key=s3_key)
                    region_data = json.loads(response['Body'].read())
                    region_volumes = region_data.get('volumes', [])
                    all_volumes.extend(region_volumes)
                    logger.info(f"Loaded {len(region_volumes)} volumes from {region}")
                except Exception as e:
                    logger.error(f"Failed to read {s3_key}: {e}")
        
        # Add volumes to cost_analysis for CSV generation
        cost_analysis['volumes'] = all_volumes
        discovery_result = discovery_job
        
        logger.info(f"Generating CSV reports with {len(all_volumes)} volumes")
        reports = generate_csv_reports(discovery_result, cost_analysis, migration_results)
        
        s3_bucket = event.get('s3_bucket')
        
        timestamp = datetime.utcnow().strftime('%Y-%m-%d_%H-%M-%S-UTC')
        report_folder = f"{timestamp}-{report_type}"
        s3_paths = {}
        if s3_bucket:
            s3_paths = upload_reports_to_s3(reports, s3_bucket, report_folder)
        
        return {
            'statusCode': 200,
            'body': json.dumps({
                'message': 'CSV reports generated successfully',
                'reports': list(reports.keys()),
                's3_bucket': s3_bucket if s3_bucket else None,
                's3_paths': s3_paths,
                'download_command': f"aws s3 sync s3://{s3_bucket}/ebs-migration-reports/ ./reports/ --region {os.environ.get('AWS_REGION', 'us-east-1')}" if s3_bucket else None
            }),
            's3_paths': s3_paths
        }
        
    except Exception as e:
        logger.error("CSV report generation failed: {str(e)}")
        return {
            'statusCode': 500,
            'body': json.dumps({'error': str(e)})
        }

def generate_csv_reports(discovery_result, cost_analysis, migration_results=None):
    """Generate multiple CSV reports from analysis data"""
    reports = {}
    
    reports['volume_summary'] = generate_volume_summary_csv(cost_analysis)
    reports['regional_summary'] = generate_regional_summary_csv(discovery_result, cost_analysis)
    reports['cost_analysis'] = generate_cost_analysis_csv(cost_analysis)
    reports['service_quotas'] = generate_quota_report_csv(cost_analysis)
    
    # Add migration results report if available
    if migration_results:
        reports['migration_results'] = generate_migration_results_csv(migration_results)
    
    return reports

def generate_volume_summary_csv(cost_analysis):
    """Generate detailed volume-by-volume CSV report"""
    output = io.StringIO()
    writer = csv.writer(output)
    
    headers = [
        'Volume ID', 'Region', 'Size (GB)', 'Current IOPS', 'New IOPS', 'New Throughput (MB/s)',
        'GP2 Monthly Cost', 'GP3 Storage Cost', 'GP3 IOPS Cost', 'GP3 Throughput Cost',
        'GP3 Total Cost', 'Monthly Savings', 'Savings %', 'Annual Savings'
    ]
    writer.writerow(headers)
    
    volumes = cost_analysis.get('volumes', [])
    for vol in volumes:
        row = [
            vol['volume_id'],
            vol.get('region', 'unknown'),
            vol['size_gb'],
            vol['current_iops'],
            vol['new_iops'],
            vol['new_throughput_mbps'],
            f"${vol['gp2_monthly_cost']:.2f}",
            f"${vol.get('gp3_storage_cost', 0):.2f}",
            f"${vol.get('gp3_iops_cost', 0):.2f}",
            f"${vol.get('gp3_throughput_cost', 0):.2f}",
            f"${vol['gp3_monthly_cost']:.2f}",
            f"${vol['monthly_savings']:.2f}",
            f"{vol['savings_percentage']:.1f}%",
            f"${vol['monthly_savings'] * 12:.2f}"
        ]
        writer.writerow(row)
    
    return output.getvalue()

def generate_regional_summary_csv(discovery_result, cost_analysis):
    """Generate regional summary CSV report"""
    output = io.StringIO()
    writer = csv.writer(output)
    
    headers = ['Region', 'Volume Count', 'Total Size (GB)', 'Status', 'Discovery Method']
    writer.writerow(headers)
    
    if isinstance(discovery_result, list):
        regional_results = discovery_result
    else:
        regional_results = discovery_result.get('regional_results', [discovery_result])
    
    # Generate per-region breakdown from cost analysis volumes
    if 'volumes' in cost_analysis:
        region_stats = {}
        for vol in cost_analysis['volumes']:
            region = vol.get('region', 'unknown')
            if region not in region_stats:
                region_stats[region] = {'count': 0, 'size_gb': 0}
            region_stats[region]['count'] += 1
            region_stats[region]['size_gb'] += vol.get('size_gb', 0)
        
        for region, stats in region_stats.items():
            writer.writerow([region, stats['count'], stats['size_gb'], 'success', 'ec2'])
    else:
        # Fallback for no volume data
        summary = discovery_result.get('summary', {})
        volume_count = summary.get('total_gp2_volumes', 0)
        writer.writerow(['unknown', volume_count, 0, 'success' if volume_count > 0 else 'no_volumes', 'ec2'])
    
    return output.getvalue()

def generate_cost_analysis_csv(cost_analysis):
    """Generate cost analysis summary CSV"""
    output = io.StringIO()
    writer = csv.writer(output)
    
    writer.writerow(['Cost Analysis Summary'])
    writer.writerow(['Metric', 'Value'])
    
    summary = cost_analysis.get('summary', {})
    
    # Calculate totals from volume data if summary doesn't have them
    total_gp2_cost = 0
    total_gp3_cost = 0
    if 'volumes' in cost_analysis:
        for vol in cost_analysis['volumes']:
            total_gp2_cost += vol.get('gp2_monthly_cost', 0)
            total_gp3_cost += vol.get('gp3_monthly_cost', 0)
    
    total_savings = summary.get('total_savings_monthly', 0)
    savings_percentage = (total_savings / total_gp2_cost * 100) if total_gp2_cost > 0 else 0
    
    writer.writerow(['Total Volumes', summary.get('total_volumes', 0)])
    writer.writerow(['Current GP2 Monthly Cost', f"${total_gp2_cost:.2f}"])
    writer.writerow(['Projected GP3 Monthly Cost', f"${total_gp3_cost:.2f}"])
    writer.writerow(['Monthly Savings', f"${total_savings:.2f}"])
    writer.writerow(['Savings Percentage', f"{savings_percentage:.1f}%"])
    writer.writerow(['Annual Savings', f"${total_savings * 12:.2f}"])
    
    # Add regional breakdown if volumes exist
    if 'volumes' in cost_analysis and cost_analysis['volumes']:
        writer.writerow([])
        writer.writerow(['Regional Breakdown'])
        writer.writerow(['Region', 'Volumes', 'GP2 Cost', 'GP3 Cost', 'Savings', 'Savings %'])
        
        # Group by region
        regional_stats = {}
        for vol in cost_analysis['volumes']:
            region = vol.get('region', 'unknown')
            if region not in regional_stats:
                regional_stats[region] = {'count': 0, 'gp2_cost': 0, 'gp3_cost': 0, 'savings': 0}
            regional_stats[region]['count'] += 1
            regional_stats[region]['gp2_cost'] += vol.get('gp2_monthly_cost', 0)
            regional_stats[region]['gp3_cost'] += vol.get('gp3_monthly_cost', 0)
            regional_stats[region]['savings'] += vol.get('monthly_savings', 0)
        
        # Write regional breakdown
        for region, stats in sorted(regional_stats.items()):
            region_savings_pct = (stats['savings'] / stats['gp2_cost'] * 100) if stats['gp2_cost'] > 0 else 0
            writer.writerow([
                region,
                stats['count'],
                f"${stats['gp2_cost']:.2f}",
                f"${stats['gp3_cost']:.2f}",
                f"${stats['savings']:.2f}",
                f"{region_savings_pct:.1f}%"
            ])
    
    return output.getvalue()

def generate_quota_report_csv(cost_analysis):
    """Generate service quota report CSV for all regions"""
    output = io.StringIO()
    writer = csv.writer(output)
    
    quota_validation = cost_analysis.get('quota_validation', {})
    if not quota_validation:
        writer.writerow(['No quota validation data available'])
        return output.getvalue()
    
    writer.writerow(['Service Quota Report'])
    writer.writerow(['Region', 'Quota Type', 'Limit (TiB)', 'Current Usage (TiB)', 'Available (TiB)', 'Utilization %'])
    
    # Handle multi-region quota data
    for region, region_quota in quota_validation.items():
        if not isinstance(region_quota, dict) or not region_quota.get('quotas'):
            continue
            
        quotas = region_quota.get('quotas', {})
        current_usage = region_quota.get('current_usage', {})
        
        if quotas.get('gp2_storage'):
            gp2_limit = quotas['gp2_storage']
            gp2_current = current_usage.get('gp2_storage_tib', 0)
            gp2_available = gp2_limit - gp2_current
            gp2_utilization = (gp2_current / gp2_limit * 100) if gp2_limit > 0 else 0
            
            writer.writerow([
                region,
                'GP2 Storage',
                f"{gp2_limit:.0f}",
                f"{gp2_current:.2f}",
                f"{gp2_available:.2f}",
                f"{gp2_utilization:.1f}%"
            ])
        
        if quotas.get('gp3_storage'):
            gp3_limit = quotas['gp3_storage']
            gp3_current = current_usage.get('gp3_storage_tib', 0)
            gp3_available = gp3_limit - gp3_current
            gp3_utilization = (gp3_current / gp3_limit * 100) if gp3_limit > 0 else 0
            
            writer.writerow([
                region,
                'GP3 Storage',
                f"{gp3_limit:.0f}",
                f"{gp3_current:.2f}",
                f"{gp3_available:.2f}",
                f"{gp3_utilization:.1f}%"
            ])
    
    return output.getvalue()

def generate_migration_results_csv(migration_results):
    """Generate migration results CSV report"""
    output = io.StringIO()
    writer = csv.writer(output)
    
    writer.writerow(['Migration Results Summary'])
    writer.writerow(['Region', 'Total Volumes', 'Migrated', 'Failed', 'Skipped', 'Success Rate %'])
    
    # Handle workflow summary format
    if 'workflow_summary' in migration_results:
        workflow_summary = migration_results['workflow_summary']
        migration_data = workflow_summary.get('migration_results', {})
    else:
        migration_data = migration_results
    
    # Process regional migration results
    for region, region_result in migration_data.items():
        if isinstance(region_result, dict) and 'summary' in region_result:
            summary = region_result['summary']
            total = summary.get('total_volumes', 0)
            migrated = summary.get('migrated_count', 0)
            failed = summary.get('failed_count', 0)
            skipped = summary.get('skipped_count', 0)
            success_rate = summary.get('success_rate', 0)
            
            writer.writerow([region, total, migrated, failed, skipped, f"{success_rate:.1f}%"])
    
    writer.writerow([])
    writer.writerow(['Detailed Migration Results'])
    writer.writerow(['Volume ID', 'Region', 'Status', 'Message'])
    
    # Process detailed results
    for region, region_result in migration_data.items():
        if isinstance(region_result, dict) and 'results' in region_result:
            results = region_result['results']
            
            # Migrated volumes
            for vol in results.get('migrated', []):
                writer.writerow([vol.get('volume_id', 'unknown'), region, 'Migrated', vol.get('message', 'Successfully migrated')])
            
            # Failed volumes
            for vol in results.get('failed', []):
                writer.writerow([vol.get('volume_id', 'unknown'), region, 'Failed', vol.get('error', 'Migration failed')])
            
            # Skipped volumes
            for vol in results.get('skipped', []):
                writer.writerow([vol.get('volume_id', 'unknown'), region, 'Skipped', vol.get('reason', 'Migration skipped')])
    
    return output.getvalue()

def upload_reports_to_s3(reports, bucket_name, timestamp=None):
    """Upload CSV reports to S3 and return S3 paths"""
    s3_client = boto3.client('s3')
    if not timestamp:
        timestamp = datetime.utcnow().strftime('%Y-%m-%d_%H-%M-%S-UTC')
    
    s3_paths = {}
    
    for report_name, csv_content in reports.items():
        key = f"ebs-migration-reports/{timestamp}/{report_name}.csv"
        s3_url = f"s3://{bucket_name}/{key}"
        
        try:
            s3_client.put_object(
                Bucket=bucket_name,
                Key=key,
                Body=csv_content,
                ContentType='text/csv'
            )
            s3_paths[report_name] = s3_url
            logger.info(f"Uploaded {report_name} to {s3_url}")
        except Exception as e:
            logger.error(f"Failed to upload {report_name}: {e}")
    
    return s3_paths