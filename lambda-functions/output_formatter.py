#!/usr/bin/env python3

import json
import logging
import os
from datetime import datetime, timezone

logger = logging.getLogger()
logger.setLevel(logging.INFO)

def lambda_handler(event, context):
    """Format Step Functions output into user-friendly readable format"""
    try:
        from ebs_migration_shared import EBSMigrationShared
        shared = EBSMigrationShared()
        
        # Check if this is an aggregation request
        if event.get('action') == 'aggregate_discovery':
            return aggregate_parallel_discovery(event)
        
        # Check if this is a chunk preparation request
        if event.get('action') == 'prepare_migration_chunks':
            return prepare_migration_chunks(event)
        
        discovery_job = event.get('discovery_job', {})
        cost_analysis = event.get('cost_analysis', {})
        
        if not discovery_job or not cost_analysis:
            return {
                'formatted_output': 'No analysis data available',
                'raw_data': event
            }
        
        # Read discovery data from S3
        discovery_s3_key = discovery_job.get('s3_key')
        if discovery_s3_key:
            discovery_volumes = shared.read_from_s3(discovery_s3_key)
            discovery_result = {
                'summary': discovery_job.get('summary', {}),
                'volumes': discovery_volumes
            }
        else:
            discovery_result = discovery_job
        
        # Read cost analysis from S3 if needed
        analysis_s3_key = cost_analysis.get('analysis_s3_key')
        if analysis_s3_key:
            cost_data = shared.read_from_s3(analysis_s3_key)
            if isinstance(cost_data, dict):
                cost_analysis.update(cost_data)
        
        formatted_output = format_analysis_results(discovery_result, cost_analysis)
        
        return {
            'formatted_output': formatted_output,
            'summary': cost_analysis.get('summary', {}),
            'timestamp': datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%SZ')
        }
        
    except Exception as e:
        logger.error("Output formatting failed: {str(e)}")
        return {
            'formatted_output': f'Error formatting output: {str(e)}',
            'raw_data': event
        }

def format_analysis_results(discovery_result, cost_analysis):
    """Format analysis results into Phase 1 style readable output"""
    
    output_lines = []
    output_lines.append("=" * 80)
    output_lines.append("EBS GP2 → GP3 Migration Analysis Results")
    output_lines.append("=" * 80)
    
    # Service Quota Validation
    quota_validation = cost_analysis.get('quota_validation', {})
    if quota_validation:
        output_lines.append("")
        output_lines.append("=== Service Quota Validation ===")
        quotas = quota_validation.get('quotas', {})
        current_usage = quota_validation.get('current_usage', {})
        
        output_lines.append(f"{'Quota':<35} {'Limit':<10} {'Current':<10} {'Available':<10}")
        output_lines.append("-" * 65)
        
        if quotas.get('gp2_storage'):
            gp2_current = current_usage.get('gp2_storage_tib', 0)
            gp2_limit = quotas['gp2_storage']
            gp2_available = gp2_limit - gp2_current
            output_lines.append(f"{'GP2 Storage (Source)':<35} {gp2_limit:<10.0f} {gp2_current:<10.2f} {gp2_available:<10.2f}")
        
        if quotas.get('gp3_storage'):
            gp3_current = current_usage.get('gp3_storage_tib', 0)
            gp3_limit = quotas['gp3_storage']
            gp3_available = gp3_limit - gp3_current
            output_lines.append(f"{'GP3 Storage (Target)':<35} {gp3_limit:<10.0f} {gp3_current:<10.2f} {gp3_available:<10.2f}")
        
        warnings = quota_validation.get('warnings', [])
        if warnings:
            output_lines.append("")
            output_lines.append("[WARNING] QUOTA WARNINGS:")
            for warning in warnings:
                output_lines.append(f"   {warning}")
        else:
            output_lines.append("")
            output_lines.append("[OK] All service quotas OK for migration")
    
    # Regional Discovery Summary
    if isinstance(discovery_result, list):
        regional_results = discovery_result
    else:
        regional_results = discovery_result.get('regional_results', [discovery_result])
    
    output_lines.append("")
    output_lines.append("=== Regional Discovery Summary ===")
    
    total_volumes = 0
    total_size_gb = 0
    
    for region_data in regional_results:
        region = region_data.get('region', 'unknown')
        volume_count = region_data.get('total_count', 0)
        size_gb = region_data.get('total_size_gb', 0)
        status = region_data.get('status', 'unknown')
        
        total_volumes += volume_count
        total_size_gb += size_gb
        
        status_icon = "[OK]" if status == 'success' else "[FAIL]"
        output_lines.append(f"{status_icon} {region}: {volume_count} volumes, {size_gb:,} GB")
    
    output_lines.append(f"[TOTAL] {total_volumes} volumes, {total_size_gb:,} GB across {len(regional_results)} regions")
    
    # Cost Analysis Summary
    summary = cost_analysis.get('summary', {})
    if summary:
        output_lines.append("")
        output_lines.append("=== Cost Analysis Summary ===")
        
        total_gp2_cost = summary.get('total_gp2_cost_monthly', 0)
        total_gp3_cost = summary.get('total_gp3_cost_monthly', 0)
        total_savings = summary.get('total_savings_monthly', 0)
        savings_percentage = summary.get('savings_percentage', 0)
        
        output_lines.append(f"Current GP2 Cost:     ${total_gp2_cost:>10.2f}/month")
        output_lines.append(f"Projected GP3 Cost:   ${total_gp3_cost:>10.2f}/month")
        output_lines.append(f"Monthly Savings:      ${total_savings:>10.2f}/month ({savings_percentage:.1f}%)")
        output_lines.append(f"Annual Savings:       ${total_savings * 12:>10.2f}/year")
        
        if savings_percentage > 0:
            output_lines.append(f"[SAVINGS] ROI: {savings_percentage:.1f}% cost reduction with GP3 migration")
        else:
            output_lines.append("[WARNING] No cost savings projected - review volume configurations")
    
    # Volume-by-Volume Analysis
    volumes = cost_analysis.get('volumes', [])
    if volumes:
        output_lines.append("")
        output_lines.append("=== Volume Analysis ===")
        
        sorted_volumes = sorted(volumes, key=lambda x: x.get('monthly_savings', 0), reverse=True)
        display_volumes = sorted_volumes[:10]
        
        for vol in display_volumes:
            vol_id = vol['volume_id']
            size = vol['size_gb']
            current_iops = vol['current_iops']
            new_iops = vol['new_iops']
            new_throughput = vol['new_throughput_mbps']
            gp2_cost = vol['gp2_monthly_cost']
            gp3_cost = vol['gp3_monthly_cost']
            savings = vol['monthly_savings']
            savings_pct = vol['savings_percentage']
            
            output_lines.append(f"{vol_id}: {size}GB, {current_iops} IOPS → GP3: {new_iops} IOPS, {new_throughput} MB/s")
            
            gp3_storage = vol.get('gp3_storage_cost', 0)
            gp3_iops_cost = vol.get('gp3_iops_cost', 0)
            gp3_throughput_cost = vol.get('gp3_throughput_cost', 0)
            
            cost_breakdown = f"  Cost: ${gp2_cost:.2f} → ${gp3_cost:.2f}"
            if gp3_iops_cost > 0 or gp3_throughput_cost > 0:
                cost_breakdown += f" (${gp3_storage:.2f} storage"
                if gp3_iops_cost > 0:
                    cost_breakdown += f" + ${gp3_iops_cost:.2f} IOPS"
                if gp3_throughput_cost > 0:
                    cost_breakdown += f" + ${gp3_throughput_cost:.2f} throughput"
                cost_breakdown += ")"
            
            cost_breakdown += f" = ${savings:.2f} savings ({savings_pct:.1f}%)"
            output_lines.append(cost_breakdown)
            output_lines.append("")
        
        if len(volumes) > 10:
            output_lines.append(f"... and {len(volumes) - 10} more volumes (showing top 10 by savings)")
    
    # Pricing Information
    pricing_source = cost_analysis.get('pricing_source', 'unknown')
    output_lines.append("")
    output_lines.append("=== Pricing Information ===")
    if pricing_source == 'aws_api':
        output_lines.append("[OK] Using live AWS Pricing API data")
    else:
        output_lines.append("[WARNING] Using fallback pricing (AWS Pricing API unavailable)")
    
    # Migration Recommendations
    output_lines.append("")
    output_lines.append("=== Migration Recommendations ===")
    
    if total_volumes == 0:
        output_lines.append("No GP2 volumes found for migration")
    elif savings_percentage > 15:
        output_lines.append(f"[RECOMMENDED] Proceed with migration ({savings_percentage:.1f}% savings)")
        output_lines.append("   * High cost savings potential")
        output_lines.append("   * Improved performance with GP3")
    elif savings_percentage > 5:
        output_lines.append(f"[PROCEED] Moderate savings available ({savings_percentage:.1f}%)")
        output_lines.append("   * Reasonable cost reduction")
        output_lines.append("   * Performance benefits with GP3")
    else:
        output_lines.append(f"[REVIEW] Limited savings ({savings_percentage:.1f}%)")
        output_lines.append("   * Consider volume-specific migration")
        output_lines.append("   * Focus on performance benefits")
    
    # CSV Reports Information
    s3_bucket = os.environ.get('S3_LOG_BUCKET', 'ebs-logs-[account-id]-[region]')
    aws_region = os.environ.get('AWS_REGION', 'us-east-1')
    
    output_lines.append("")
    output_lines.append("=== CSV Reports Generated ===")
    output_lines.append("[CSV] Detailed CSV reports have been generated and uploaded to S3:")
    output_lines.append("")
    output_lines.append(f"S3 Bucket: {s3_bucket}")
    output_lines.append("S3 Path: ebs-migration-reports/[timestamp]/")
    output_lines.append("")
    output_lines.append("Available Reports:")
    output_lines.append("* volume_summary.csv - Detailed volume-by-volume analysis")
    output_lines.append("* cost_analysis.csv - Financial summary and projections")
    output_lines.append("* regional_summary.csv - Multi-region discovery results")
    output_lines.append("* service_quotas.csv - Current usage vs service limits")
    output_lines.append("")
    output_lines.append("Download Commands:")
    output_lines.append(f"aws s3 sync s3://{s3_bucket}/ebs-migration-reports/ ./reports/ --region {aws_region}")
    output_lines.append(f"aws s3 ls s3://{s3_bucket}/ebs-migration-reports/ --recursive --region {aws_region}")
    
    # Next Steps
    output_lines.append("")
    output_lines.append("=== Next Steps ===")
    output_lines.append("1. Download CSV reports using the commands above")
    output_lines.append("2. Review volume-specific analysis in volume_summary.csv")
    output_lines.append("3. Test migration in non-production environment")
    output_lines.append("4. Execute migration with dry_run=false")
    output_lines.append("5. Monitor performance post-migration")
    
    output_lines.append("")
    output_lines.append("=" * 80)
    
    return "\n".join(output_lines)

def aggregate_parallel_discovery(event):
    """Aggregate results from parallel regional discovery"""
    job_id = event.get('job_id')
    regional_discovery_results = event.get('regional_discovery_results', [])
    dry_run = event.get('dry_run', True)
    
    # Flatten regional results from all parallel executions
    all_regional_results = []
    s3_bucket = None
    total_volumes = 0
    
    for result in regional_discovery_results:
        if not s3_bucket:
            s3_bucket = result.get('s3_bucket')
        
        regional_results = result.get('regional_results', [])
        for regional_result in regional_results:
            all_regional_results.append(regional_result)
            total_volumes += regional_result.get('count', 0)
    
    # Return aggregated discovery job format
    return {
        'job_id': job_id,
        's3_bucket': s3_bucket,
        'regional_results': all_regional_results,
        'summary': {
            'total_gp2_volumes': total_volumes,
            'regions_scanned': len(all_regional_results)
        },
        'dry_run': dry_run
    }

def prepare_migration_chunks(event):
    """Prepare migration chunks for large regions (>700 volumes)"""
    import boto3
    import json
    
    region_data = event.get('region_data', {})
    job_id = event.get('job_id')
    s3_bucket = event.get('s3_bucket')
    chunk_size = event.get('chunk_size', 700)
    
    region = region_data.get('region')
    volume_count = region_data.get('count', 0)
    s3_key = region_data.get('s3_key')
    
    logger.info(f"Preparing chunks for {region}: {volume_count} volumes, chunk size {chunk_size}")
    
    # Read volume data from S3
    s3_client = boto3.client('s3')
    try:
        response = s3_client.get_object(Bucket=s3_bucket, Key=s3_key)
        volumes = json.loads(response['Body'].read())
    except Exception as e:
        logger.error(f"Failed to read volumes from S3: {e}")
        return {
            'chunks': [],
            'job_id': job_id,
            's3_bucket': s3_bucket
        }
    
    # Split into chunks
    chunks = []
    for i in range(0, len(volumes), chunk_size):
        chunk_volumes = volumes[i:i + chunk_size]
        volume_ids = [vol['VolumeId'] for vol in chunk_volumes]
        
        chunks.append({
            'region': region,
            'volume_ids': volume_ids,
            'chunk_index': i // chunk_size,
            'chunk_size': len(volume_ids)
        })
    
    logger.info(f"Created {len(chunks)} chunks for {region}")
    
    return {
        'chunks': chunks,
        'job_id': job_id,
        's3_bucket': s3_bucket
    }