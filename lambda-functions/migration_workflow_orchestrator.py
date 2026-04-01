#!/usr/bin/env python3
"""
Migration Workflow Orchestrator Lambda Function
Integrates all components into a single headless workflow
Addresses colleague feedback for fully automated solution
"""

import json
import boto3
import logging
from typing import Dict, List, Optional
from datetime import datetime
import os
from ebs_migration_shared import EBSMigrationCore

logger = logging.getLogger()
logger.setLevel(logging.INFO)

class MigrationWorkflowOrchestrator:
    """Orchestrates the complete EBS migration workflow"""
    
    def __init__(self, region: str = None):
        self.region = region or os.environ.get('AWS_REGION', 'us-east-1')
        self.core = EBSMigrationCore(self.region)
        _deploy_region = os.environ.get('AWS_REGION', 'us-east-1')
        self.lambda_client = boto3.client('lambda', region_name=_deploy_region)
        self.stepfunctions_client = boto3.client('stepfunctions', region_name=_deploy_region)
        
        # Configuration from environment
        self.sns_topic = os.environ.get('SNS_TOPIC_ARN', '')
        self.s3_bucket = os.environ.get('S3_LOG_BUCKET', '')
        self.auto_approval_threshold = float(os.environ.get('AUTO_APPROVAL_THRESHOLD', '5.0'))  # $5/month minimum savings
        self.cost_analyzer_function = os.environ.get('COST_ANALYZER_FUNCTION', 'ebs-cost-analyzer')
        self.volume_discoverer_function = os.environ.get('VOLUME_DISCOVERER_FUNCTION', 'ebs-volume-discoverer')
        self.migration_orchestrator_function = os.environ.get('MIGRATION_ORCHESTRATOR_FUNCTION', 'ebs-migration-orchestrator')
        self.compliance_monitor_function = os.environ.get('COMPLIANCE_MONITOR_FUNCTION', 'ebs-compliance-monitor')

    def invoke_lambda_function(self, function_name: str, payload: Dict) -> Dict:
        """Invoke Lambda function with error handling and retry logic"""
        max_retries = 3
        retry_delay = 2
        
        for attempt in range(max_retries):
            try:
                response = self.lambda_client.invoke(
                    FunctionName=function_name,
                    InvocationType='RequestResponse',
                    Payload=json.dumps(payload)
                )
                
                if response['StatusCode'] == 200:
                    result = json.loads(response['Payload'].read())
                    if 'body' in result:
                        return json.loads(result['body'])
                    return result
                else:
                    raise Exception(f"Lambda invocation failed with status {response['StatusCode']}")
                    
            except Exception as e:
                if attempt < max_retries - 1:
                    logger.warning("Lambda invocation attempt {attempt + 1} failed: {e}")
                    import time
                    time.sleep(retry_delay * (2 ** attempt))
                    continue
                else:
                    logger.error("Failed to invoke {function_name}: {e}")
                    raise

    def discover_volumes(self, regions: List[str] = None, tag_filters: List[Dict] = None, 
                        skip_root: bool = True, use_ssm: bool = False) -> Dict:
        """Step 1: Discover GP2 volumes across regions"""
        logger.info("Step 1: Discovering GP2 volumes")
        
        payload = {
            'regions': regions or [],
            'all_regions': not regions,  # If no regions specified, scan all
            'tag_filters': tag_filters or [],
            'skip_root': skip_root,
            'use_ssm': use_ssm,
            'include_cost_analysis': False  # We'll do cost analysis separately
        }
        
        try:
            discovery_result = self.invoke_lambda_function(
                self.volume_discoverer_function, 
                payload
            )
            
            logger.info("Discovery completed: {discovery_result['summary']['total_gp2_volumes']} volumes found")
            return discovery_result
            
        except Exception as e:
            logger.error("Volume discovery failed: {e}")
            return {
                'summary': {'total_gp2_volumes': 0},
                'all_volumes': [],
                'error': str(e)
            }

    def analyze_costs(self, volumes: List[Dict], batch_size: int = 100) -> Dict:
        """Step 2: Analyze costs and ROI for discovered volumes - Enhanced with batching"""
        logger.info("Step 2: Analyzing costs for {len(volumes)} volumes")
        
        if not volumes:
            return {'cost_analysis': {}, 'quota_validation': {'quota_ok': True}}
        
        # Group volumes by region for cost analysis
        volumes_by_region = {}
        for volume in volumes:
            region = volume.get('Region', self.region)
            if region not in volumes_by_region:
                volumes_by_region[region] = []
            volumes_by_region[region].append(volume)
        
        cost_analyses = {}
        quota_validations = {}
        
        for region, region_volumes in volumes_by_region.items():
            try:
                # Process large volume lists in batches to avoid Lambda timeouts
                if len(region_volumes) > batch_size:
                    logger.info(f"Processing {len(region_volumes)} volumes in batches of {batch_size} for {region}")
                    
                    region_cost_analysis = {'volumes': [], 'summary': {'total_volumes': 0, 'total_monthly_savings': 0}}
                    region_quota_validation = {'quota_ok': True, 'warnings': []}
                    
                    # Process in batches
                    for i in range(0, len(region_volumes), batch_size):
                        batch = region_volumes[i:i + batch_size]
                        logger.info(f"Processing batch {i//batch_size + 1} for {region}: {len(batch)} volumes")
                        
                        payload = {
                            'region': region,
                            'volume_ids': [vol['VolumeId'] for vol in batch],
                            'lambda_region': os.environ.get('AWS_REGION', 'us-east-1')
                        }
                        
                        batch_result = self.invoke_lambda_function(
                            self.cost_analyzer_function,
                            payload
                        )
                        
                        # Aggregate batch results
                        if 'cost_analysis' in batch_result and 'volumes' in batch_result['cost_analysis']:
                            region_cost_analysis['volumes'].extend(batch_result['cost_analysis']['volumes'])
                            if 'summary' in batch_result['cost_analysis']:
                                region_cost_analysis['summary']['total_volumes'] += batch_result['cost_analysis']['summary'].get('total_volumes', 0)
                                region_cost_analysis['summary']['total_monthly_savings'] += batch_result['cost_analysis']['summary'].get('total_savings_monthly', 0)
                        
                        # Aggregate quota validation
                        if 'quota_validation' in batch_result:
                            if not batch_result['quota_validation'].get('quota_ok', True):
                                region_quota_validation['quota_ok'] = False
                            region_quota_validation['warnings'].extend(batch_result['quota_validation'].get('warnings', []))
                    
                    cost_analyses[region] = region_cost_analysis
                    quota_validations[region] = region_quota_validation
                    
                else:
                    # Process normally for smaller volume counts
                    payload = {
                        'region': region,
                        'volume_ids': [vol['VolumeId'] for vol in region_volumes],
                        'lambda_region': os.environ.get('AWS_REGION', 'us-east-1')
                    }
                    
                    result = self.invoke_lambda_function(
                        self.cost_analyzer_function,
                        payload
                    )
                    
                    cost_analyses[region] = result.get('cost_analysis', {})
                    quota_validations[region] = result.get('quota_validation', {})
                
            except Exception as e:
                logger.error(f"Cost analysis failed for {region}: {e}")
                cost_analyses[region] = {'error': str(e)}
                quota_validations[region] = {'quota_ok': False, 'error': str(e)}
        
        return {
            'cost_analysis': cost_analyses,
            'quota_validation': quota_validations
        }

    def make_migration_decision(self, cost_analysis: Dict, quota_validation: Dict, 
                              auto_approve: bool = True) -> Dict:
        """Step 3: Make intelligent migration decisions based on cost analysis"""
        logger.info("Step 3: Making migration decisions")
        
        decisions = {
            'approved_volumes': [],
            'rejected_volumes': [],
            'total_potential_savings': 0,
            'decision_criteria': {
                'auto_approval_threshold': self.auto_approval_threshold,
                'quota_validation_required': True
            }
        }
        
        for region, analysis in cost_analysis.items():
            if 'error' in analysis:
                continue
                
            region_quota = quota_validation.get(region, {})
            if not region_quota.get('quota_ok', False):
                logger.warning(f"Quota validation failed for {region}: {region_quota.get('warnings', [])}")
                continue
            
            for volume_analysis in analysis.get('volumes', []):
                monthly_savings = volume_analysis.get('monthly_savings', 0)
                volume_id = volume_analysis.get('volume_id')
                
                # Decision logic - Auto-approve ANY volume with positive savings
                if monthly_savings > 0:
                    reason = f'Auto-approved: ${monthly_savings:.2f}/month savings'
                    if auto_approve and monthly_savings >= self.auto_approval_threshold:
                        reason += f' (>= ${self.auto_approval_threshold:.2f} threshold)'
                    else:
                        reason += ' (any positive savings beneficial)'
                    
                    decisions['approved_volumes'].append({
                        'volume_id': volume_id,
                        'region': region,
                        'monthly_savings': monthly_savings,
                        'reason': reason
                    })
                    decisions['total_potential_savings'] += monthly_savings
                else:
                    decisions['rejected_volumes'].append({
                        'volume_id': volume_id,
                        'region': region,
                        'monthly_savings': monthly_savings,
                        'reason': f'Rejected: No cost savings (${monthly_savings:.2f}/month)'
                    })
        
        logger.info("Migration decisions: {len(decisions['approved_volumes'])} approved, "
                   f"{len(decisions['rejected_volumes'])} rejected, "
                   f"${decisions['total_potential_savings']:.2f}/month total savings")
        
        return decisions

    def execute_migrations(self, approved_volumes: List[Dict], dry_run: bool = False, max_batch_size: int = 50) -> Dict:
        """Step 4: Execute migrations for approved volumes - Enhanced with large-scale batching"""
        logger.info("Step 4: Executing migrations for {len(approved_volumes)} volumes (dry_run={dry_run})")
        
        if not approved_volumes:
            return {'summary': {'total_volumes': 0}, 'results': {}}
        
        # Group by region for batch processing
        volumes_by_region = {}
        for volume_decision in approved_volumes:
            region = volume_decision['region']
            if region not in volumes_by_region:
                volumes_by_region[region] = []
            volumes_by_region[region].append(volume_decision['volume_id'])
        
        migration_results = {}
        
        for region, volume_ids in volumes_by_region.items():
            try:
                # For large volume counts, process in smaller batches to avoid timeouts
                if len(volume_ids) > max_batch_size:
                    logger.info(f"Processing {len(volume_ids)} volumes in batches of {max_batch_size} for {region}")
                    
                    region_results = {'summary': {'total_volumes': len(volume_ids), 'migrated_count': 0, 'failed_count': 0, 'skipped_count': 0}, 'results': {'migrated': [], 'failed': [], 'skipped': []}}
                    
                    # Process in batches
                    for i in range(0, len(volume_ids), max_batch_size):
                        batch_ids = volume_ids[i:i + max_batch_size]
                        logger.info(f"Processing migration batch {i//max_batch_size + 1} for {region}: {len(batch_ids)} volumes")
                        
                        payload = {
                            'region': region,
                            'volume_ids': batch_ids,
                            'dry_run': dry_run,
                            'batch_size': 10,  # Internal batch size for migration orchestrator
                            'source': 'workflow_orchestrator_batch',
                            'lambda_region': os.environ.get('AWS_REGION', 'us-east-1'),
                            'auto_approve': True
                        }
                        
                        batch_result = self.invoke_lambda_function(
                            self.migration_orchestrator_function,
                            payload
                        )
                        
                        # Aggregate batch results
                        if 'summary' in batch_result:
                            region_results['summary']['migrated_count'] += batch_result['summary'].get('migrated_count', 0)
                            region_results['summary']['failed_count'] += batch_result['summary'].get('failed_count', 0)
                            region_results['summary']['skipped_count'] += batch_result['summary'].get('skipped_count', 0)
                        
                        if 'results' in batch_result:
                            for result_type in ['migrated', 'failed', 'skipped']:
                                if result_type in batch_result['results']:
                                    region_results['results'][result_type].extend(batch_result['results'][result_type])
                    
                    # Calculate success rate
                    if region_results['summary']['total_volumes'] > 0:
                        region_results['summary']['success_rate'] = (region_results['summary']['migrated_count'] / region_results['summary']['total_volumes']) * 100
                    
                    migration_results[region] = region_results
                    
                else:
                    # Process normally for smaller volume counts
                    payload = {
                        'region': region,
                        'volume_ids': volume_ids,
                        'dry_run': dry_run,
                        'batch_size': 10,
                        'source': 'workflow_orchestrator',
                        'lambda_region': os.environ.get('AWS_REGION', 'us-east-1'),
                        'auto_approve': True
                    }
                    
                    result = self.invoke_lambda_function(
                        self.migration_orchestrator_function,
                        payload
                    )
                    
                    migration_results[region] = result
                
            except Exception as e:
                logger.error(f"Migration execution failed for {region}: {e}")
                migration_results[region] = {
                    'summary': {'total_volumes': len(volume_ids), 'failed_count': len(volume_ids)},
                    'error': str(e)
                }
        
        return migration_results

    def initialize_job_status(self, job_id: str, total_volumes: int):
        """Initialize job status for Phase 2 completion tracking"""
        try:
            dynamodb = boto3.resource('dynamodb', region_name=os.environ.get('AWS_REGION', 'us-east-1'))
            job_status_table = dynamodb.Table(os.environ.get('JOBS_TABLE', 'ebs-migration-jobs'))
            job_status_table.put_item(
                Item={
                    'job_id': job_id,
                    'total_volumes': total_volumes,
                    'completed_volumes': 0,
                    'failed_volumes': 0,
                    'job_status': 'in_progress',
                    'created_at': datetime.utcnow().isoformat(),
                    'teams_notified': set()
                }
            )
            logger.info(f"Initialized job status for {job_id}: {total_volumes} volumes")
        except Exception as e:
            logger.warning(f"Failed to initialize job status: {e}")

    def execute_migrations_with_job_id(self, approved_volumes: List[Dict], dry_run: bool = False, job_id: str = None, max_batch_size: int = 50) -> Dict:
        """Execute migrations with job_id for S3-based data reading"""
        logger.info(f"Executing migrations for {len(approved_volumes)} volumes with job_id: {job_id} (dry_run={dry_run})")
        
        # Initialize job status for completion tracking
        if job_id:
            self.initialize_job_status(job_id, len(approved_volumes))
        
        if not approved_volumes:
            return {'summary': {'total_volumes': 0}, 'results': {}}
        
        # Group by region for batch processing
        volumes_by_region = {}
        for volume_decision in approved_volumes:
            region = volume_decision['region']
            if region not in volumes_by_region:
                volumes_by_region[region] = []
            volumes_by_region[region].append(volume_decision['volume_id'])
        
        migration_results = {}
        
        for region, volume_ids in volumes_by_region.items():
            try:
                payload = {
                    'region': region,
                    'volume_ids': volume_ids,
                    'dry_run': dry_run,
                    'batch_size': 10,
                    'source': 'workflow_orchestrator_with_job_id',
                    'job_id': job_id,
                    'auto_approve': True
                }
                
                result = self.invoke_lambda_function(
                    self.migration_orchestrator_function,
                    payload
                )
                
                # Store Lambda result temporarily
                migration_results[region] = result
                logger.info(f"Migration orchestrator completed for {region}: {result.get('summary', {})}")
            except Exception as e:
                logger.error(f"Migration execution failed for {region}: {e}")
                migration_results[region] = {
                    'summary': {'total_volumes': len(volume_ids), 'failed_count': len(volume_ids)},
                    'error': str(e)
                }
        
        # After all regions complete, read final accumulated totals from DynamoDB
        if job_id:
            try:
                import boto3
                import time
                dynamodb = boto3.resource('dynamodb', region_name=os.environ.get('AWS_REGION', 'us-east-1'))
                jobs_table = dynamodb.Table(os.environ.get('JOBS_TABLE', 'ebs-migration-jobs'))
                
                # Poll DynamoDB with exponential backoff instead of fixed wait
                max_attempts = 5
                wait_time = 2
                for attempt in range(max_attempts):
                    response = jobs_table.get_item(Key={'job_id': job_id})
                    if 'Item' in response:
                        item = response['Item']
                        # Check if data is ready (has expected fields)
                        if item.get('total_volumes', 0) > 0:
                            break
                    if attempt < max_attempts - 1:
                        logger.info(f"Waiting for DynamoDB data (attempt {attempt + 1}/{max_attempts})...")
                        time.sleep(wait_time)
                        wait_time = min(wait_time * 2, 30)  # Exponential backoff, max 30s
                
                response = jobs_table.get_item(Key={'job_id': job_id})
                if 'Item' in response:
                    item = response['Item']
                    total_discovered = int(item.get('total_volumes', 0))
                    final_summary = {
                        'total_volumes': total_discovered,
                        'migrated_count': int(item.get('migrated_count', 0)),
                        'failed_count': int(item.get('failed_count', 0)),
                        'skipped_count': int(item.get('skipped_count', 0)),
                        'success_rate': (int(item.get('migrated_count', 0)) / total_discovered * 100) if total_discovered > 0 else 0
                    }
                    # Replace all region results with accumulated totals but preserve failures_csv
                    for region in migration_results.keys():
                        failures_csv = migration_results[region].get('failures_csv')
                        migration_results[region] = {'summary': final_summary, 'results': {}, 'failures_csv': failures_csv}
                    logger.info(f"Using final DynamoDB totals: {final_summary}")
            except Exception as e:
                logger.warning(f"Failed to read final DynamoDB totals: {e}")
        
        return migration_results

    def monitor_compliance(self, migration_results: Dict) -> Dict:
        """Step 5: Monitor compliance and generate reports"""
        logger.info("Step 5: Monitoring compliance and generating reports")
        
        compliance_results = {}
        
        # Generate compliance reports for each region
        for region in migration_results.keys():
            try:
                payload = {
                    'region': region,
                    'action': 'compliance_report'
                }
                
                result = self.invoke_lambda_function(
                    self.compliance_monitor_function,
                    payload
                )
                
                compliance_results[region] = result
                
            except Exception as e:
                logger.error(f"Compliance monitoring failed for {region}: {e}")
                compliance_results[region] = {'error': str(e)}
        
        return compliance_results

    def generate_workflow_summary(self, discovery_result: Dict, cost_analysis: Dict, 
                                migration_decisions: Dict, migration_results: Dict, 
                                compliance_results: Dict) -> Dict:
        """Generate comprehensive workflow summary"""
        
        # Calculate totals
        total_volumes_discovered = discovery_result.get('summary', {}).get('total_gp2_volumes', 0)
        total_approved = len(migration_decisions.get('approved_volumes', []))
        total_rejected = len(migration_decisions.get('rejected_volumes', []))
        total_potential_savings = migration_decisions.get('total_potential_savings', 0)
        
        # Use first region's summary if it contains accumulated totals, otherwise sum all regions
        total_migrated = 0
        total_failed = 0
        total_skipped = 0
        
        first_region_result = list(migration_results.values())[0] if migration_results else {}
        if (first_region_result.get('summary', {}).get('total_volumes', 0) == total_volumes_discovered and 
            total_volumes_discovered > 0):
            # Use accumulated totals from DynamoDB
            total_migrated = first_region_result['summary'].get('migrated_count', 0)
            total_failed = first_region_result['summary'].get('failed_count', 0)
            total_skipped = first_region_result['summary'].get('skipped_count', 0)
            logger.info(f"Using accumulated totals: {total_migrated} migrated, {total_failed} failed, {total_skipped} skipped")
        else:
            # Fallback to summing individual results
            for region_result in migration_results.values():
                if 'summary' in region_result:
                    total_migrated += region_result['summary'].get('migrated_count', 0)
                    total_failed += region_result['summary'].get('failed_count', 0)
                    total_skipped += region_result['summary'].get('skipped_count', 0)
                elif 'results' in region_result:
                    total_migrated += len(region_result['results'].get('migrated', []))
                    total_failed += len(region_result['results'].get('failed', []))
                    total_skipped += len(region_result['results'].get('skipped', []))
            logger.info(f"Using summed totals: {total_migrated} migrated, {total_failed} failed, {total_skipped} skipped")
        
        summary = {
            'workflow_summary': {
                'execution_timestamp': datetime.utcnow().isoformat(),
                'total_volumes_discovered': total_volumes_discovered,
                'total_approved_for_migration': total_approved,
                'total_rejected': total_rejected,
                'total_successfully_migrated': total_migrated,
                'total_failed_migrations': total_failed,
                'total_skipped_migrations': total_skipped,
                'migration_success_rate': (total_migrated / total_approved * 100) if total_approved > 0 else 0,
                'total_monthly_savings_potential': round(total_potential_savings, 2),
                'annual_savings_potential': round(total_potential_savings * 12, 2)
            },
            'discovery_result': discovery_result,
            'cost_analysis': cost_analysis,
            'migration_decisions': migration_decisions,
            'migration_results': migration_results,
            'compliance_results': compliance_results
        }
        
        return summary

    def send_workflow_notifications(self, workflow_summary: Dict):
        """Send comprehensive workflow notifications"""
        if not self.sns_topic:
            return
        
        summary = workflow_summary['workflow_summary']
        
        subject = f"EBS GP2→GP3 Migration Workflow Complete - {summary['total_successfully_migrated']} volumes migrated"
        
        migrated = summary.get('total_successfully_migrated', summary.get('migrated_count', 0))
        failed = summary.get('total_failed_migrations', summary.get('failed_count', 0))
        total_discovered = summary.get('total_volumes_discovered', 0)
        
        message = f"""EBS GP2 to GP3 Migration Workflow Summary

Execution Time: {summary['execution_timestamp']}

Discovery Results:
- Total GP2 volumes found: {total_discovered}
- Approved for migration: {summary['total_approved_for_migration']}
- Rejected (no savings): {summary['total_rejected']}

Migration Results:
- Migration requests submitted: {migrated}
- API calls successful: {migrated}
- Volumes now modifying: {migrated}
- Failed migrations: {failed}
- Success rate: {(migrated / total_discovered * 100) if total_discovered > 0 else 0:.1f}%
"""
        
        # Add failures CSV link if failures exist
        if failed > 0:
            failures_csv = self.get_failures_csv_path(workflow_summary)
            if failures_csv:
                message += f"""
Failed Volume Details:
- Detailed failure report: {failures_csv}
- CloudWatch Logs: /aws/lambda/ebs-migration-orchestrator
"""
        
        message += f"""
Note: EBS volume modifications are asynchronous and may take several hours to complete.
Check AWS Console or CloudWatch for final completion status.

Cost Impact:
- Monthly savings potential: ${summary['total_monthly_savings_potential']:.2f}
- Annual savings potential: ${summary['annual_savings_potential']:.2f}

This was an automated workflow execution. Check CloudWatch logs for detailed results.
"""
        
        self.core.send_sns_notification(self.sns_topic, subject, message)

    def get_failures_csv_path(self, workflow_summary: Dict) -> Optional[str]:
        """Extract failures CSV path from migration results"""
        try:
            migration_results = workflow_summary.get('migration_results', {})
            for region_result in migration_results.values():
                if isinstance(region_result, dict) and 'failures_csv' in region_result:
                    csv_path = region_result['failures_csv']
                    if csv_path:
                        logger.info(f"Found failures CSV: {csv_path}")
                        return csv_path
            logger.info(f"No failures_csv found in migration_results keys: {list(migration_results.keys())}")
            return None
        except Exception as e:
            logger.warning(f"Failed to extract failures CSV path: {e}")
            return None

    def upload_workflow_logs(self, workflow_summary: Dict):
        """Upload comprehensive workflow logs to S3"""
        if not self.s3_bucket:
            return
        
        timestamp = datetime.utcnow().strftime('%Y%m%d-%H%M%S')
        key = f"ebs-workflow-executions/{timestamp}/complete-workflow-summary.json"
        
        self.core.upload_to_s3(workflow_summary, key)

    def execute_workflow_with_existing_data(self, discovery_job: Dict, cost_analysis: Dict, 
                                          dry_run: bool = False, auto_approve: bool = True) -> Dict:
        """Execute workflow using existing discovery and cost analysis data from Step Functions"""
        
        logger.info("Executing workflow with existing discovery and cost analysis data")
        
        try:
            # Load discovery data from S3
            from ebs_migration_shared import EBSMigrationShared
            shared = EBSMigrationShared()
            
            discovery_s3_key = discovery_job.get('s3_key')
            if discovery_s3_key:
                discovery_volumes = shared.read_from_s3(discovery_s3_key)
                discovery_result = {
                    'summary': discovery_job.get('summary', {}),
                    'all_volumes': discovery_volumes if isinstance(discovery_volumes, list) else []
                }
            else:
                discovery_result = discovery_job
            
            # Load cost analysis data from S3
            analysis_s3_key = cost_analysis.get('s3_key')
            if analysis_s3_key:
                cost_analysis_data = shared.read_from_s3(analysis_s3_key)
                logger.info(f"Loaded cost analysis from S3: {len(cost_analysis_data.get('volumes', []))} volumes analyzed")
            else:
                cost_analysis_data = cost_analysis
                logger.info("Using cost analysis data directly from Step Functions")
            
            volume_count = discovery_result['summary']['total_gp2_volumes']
            logger.info(f"Processing {volume_count} volumes from existing discovery data")
            
            if volume_count == 0:
                logger.info("No GP2 volumes found in discovery data")
                return {
                    'status': 'completed',
                    'message': 'No GP2 volumes found for migration',
                    'discovery_result': discovery_result
                }
            
            # Transform cost analysis data to expected format for migration decisions
            # Handle both direct cost analysis data and S3-loaded data
            transformed_cost_analysis = {}
            quota_validation = cost_analysis_data.get('quota_validation', {})
            
            # Transform cost analysis data to expected format for migration decisions
            # The cost analyzer returns {volumes: [...], summary: {...}, quota_validation: {...}}
            # But make_migration_decision expects {region: {volumes: [...]}}
            transformed_cost_analysis = {}
            quota_validation = cost_analysis_data.get('quota_validation', {})
            
            # Group volumes by region for migration decision logic
            volumes_list = cost_analysis_data.get('volumes', [])
            logger.info(f"Processing {len(volumes_list)} volumes from cost analysis")
            
            for volume_analysis in volumes_list:
                region = volume_analysis.get('region', 'unknown')
                if region not in transformed_cost_analysis:
                    transformed_cost_analysis[region] = {'volumes': []}
                transformed_cost_analysis[region]['volumes'].append(volume_analysis)
            
            total_volumes_processed = sum(len(data.get('volumes', [])) for data in transformed_cost_analysis.values())
            logger.info(f"Total volumes after transformation: {total_volumes_processed}")
            logger.info(f"Transformed cost analysis for regions: {list(transformed_cost_analysis.keys())}")
            
            # Log volume details for debugging
            for region, data in transformed_cost_analysis.items():
                volumes_with_savings = [v for v in data.get('volumes', []) if v.get('monthly_savings', 0) > 0]
                logger.info(f"Region {region}: {len(data.get('volumes', []))} total volumes, {len(volumes_with_savings)} with positive savings")
            
            # Validate transformed data before making decisions
            if not transformed_cost_analysis:
                logger.error("No cost analysis data after transformation - cannot proceed with migration decisions")
                return {
                    'status': 'failed',
                    'error': 'Cost analysis data transformation failed - no volumes to process',
                    'debug_info': {
                        'original_cost_data_keys': list(cost_analysis_data.keys()) if isinstance(cost_analysis_data, dict) else 'not_dict',
                        'cost_data_type': type(cost_analysis_data).__name__
                    }
                }
            
            # Step 3: Make migration decisions using transformed cost analysis
            migration_decisions = self.make_migration_decision(
                transformed_cost_analysis, 
                quota_validation, 
                auto_approve
            )
            
            logger.info(f"Migration decisions: {len(migration_decisions['approved_volumes'])} approved, {len(migration_decisions['rejected_volumes'])} rejected")
            
            # Validate migration decisions
            if len(migration_decisions['approved_volumes']) == 0 and total_volumes_processed > 0:
                logger.warning(f"No volumes approved for migration despite {total_volumes_processed} volumes processed - check auto-approval logic")
            
            # Step 4: Execute migrations (if approved volumes exist)
            migration_results = {}
            if migration_decisions['approved_volumes']:
                # Pass job_id to migration orchestrator for S3-based data reading
                job_id = discovery_job.get('job_id')
                migration_results = self.execute_migrations_with_job_id(
                    migration_decisions['approved_volumes'], 
                    dry_run,
                    job_id
                )
            else:
                logger.info("No volumes approved for migration")
            
            # Step 5: Monitor compliance
            compliance_results = self.monitor_compliance(migration_results)
            
            # Generate comprehensive summary
            workflow_summary = self.generate_workflow_summary(
                discovery_result, {'cost_analysis': cost_analysis_data}, migration_decisions, 
                migration_results, compliance_results
            )
            
            # Send notifications and upload logs (if not dry run)
            if not dry_run:
                self.send_workflow_notifications(workflow_summary)
                self.upload_workflow_logs(workflow_summary)
            
            logger.info("Workflow execution with existing data completed successfully")
            return {
                'status': 'completed',
                'job_id': discovery_job.get('job_id'),
                'summary': workflow_summary['workflow_summary']  # Only return summary, not full data
            }
            
        except Exception as e:
            logger.error(f"Workflow execution with existing data failed: {e}")
            return {
                'status': 'failed',
                'error': str(e),
                'timestamp': datetime.utcnow().isoformat()
            }

    def execute_complete_workflow(self, regions: List[str] = None, tag_filters: List[Dict] = None,
                                skip_root: bool = True, use_ssm: bool = False, 
                                dry_run: bool = False, auto_approve: bool = True) -> Dict:
        """Execute the complete end-to-end migration workflow - Enhanced for large-scale operations"""
        
        logger.info("Starting complete EBS GP2→GP3 migration workflow")
        
        try:
            # Step 1: Discover volumes
            discovery_result = self.discover_volumes(regions, tag_filters, skip_root, use_ssm)
            
            volume_count = discovery_result['summary']['total_gp2_volumes']
            if volume_count == 0:
                logger.info("No GP2 volumes found - workflow complete")
                return {
                    'status': 'completed',
                    'message': 'No GP2 volumes found for migration',
                    'discovery_result': discovery_result
                }
            
            # Estimate processing requirements for large-scale operations
            cost_estimate = self.core.estimate_processing_time(volume_count, 'cost_analysis')
            migration_estimate = self.core.estimate_processing_time(volume_count, 'migration')
            
            logger.info("Processing {volume_count} volumes - Cost analysis: {cost_estimate['estimated_minutes']}min, Migration: {migration_estimate['estimated_minutes']}min")
            
            if cost_estimate['requires_batching']:
                logger.info("Large volume count detected - using batching with recommended batch size: {cost_estimate['recommended_batch_size']}")
            
            # Step 2: Analyze costs (with intelligent batching)
            batch_size = cost_estimate['recommended_batch_size'] if cost_estimate['requires_batching'] else 100
            cost_analysis = self.analyze_costs(discovery_result['all_volumes'], batch_size)
            
            # Step 3: Make migration decisions - Fix cost analysis structure
            if 'cost_analysis' in cost_analysis:
                cost_data = cost_analysis['cost_analysis']
                quota_data = cost_analysis.get('quota_validation', {})
            else:
                cost_data = cost_analysis
                quota_data = cost_analysis.get('quota_validation', {})
            
            migration_decisions = self.make_migration_decision(
                cost_data, 
                quota_data, 
                auto_approve
            )
            
            # Step 4: Execute migrations (if approved volumes exist)
            migration_results = {}
            if migration_decisions['approved_volumes']:
                migration_results = self.execute_migrations(
                    migration_decisions['approved_volumes'], 
                    dry_run
                )
            
            # Step 5: Monitor compliance
            compliance_results = self.monitor_compliance(migration_results)
            
            # Generate comprehensive summary
            workflow_summary = self.generate_workflow_summary(
                discovery_result, cost_analysis, migration_decisions, 
                migration_results, compliance_results
            )
            
            # Send notifications and upload logs (if not dry run)
            if not dry_run:
                self.send_workflow_notifications(workflow_summary)
                self.upload_workflow_logs(workflow_summary)
            
            logger.info("Complete EBS migration workflow finished successfully")
            return {
                'status': 'completed',
                'workflow_summary': workflow_summary
            }
            
        except Exception as e:
            logger.error(f"Workflow execution failed: {e}")
            return {
                'status': 'failed',
                'error': str(e),
                'timestamp': datetime.utcnow().isoformat()
            }


def lambda_handler(event, context):
    """Lambda handler for workflow orchestration"""
    try:
        # Parse input parameters
        regions = event.get('regions', [])
        tag_filters = event.get('tag_filters', [])
        skip_root = event.get('skip_root', True)
        use_ssm = event.get('use_ssm', False)
        dry_run = event.get('dry_run', False)
        auto_approve = event.get('auto_approve', True)
        
        # Determine execution mode
        execution_mode = event.get('execution_mode', 'complete_workflow')
        
        orchestrator = MigrationWorkflowOrchestrator()
        
        if execution_mode == 'send_notification_only':
            # New mode: Use discovery and cost data from Step Functions, migration counts from DynamoDB
            job_id = event.get('job_id')
            discovery_job = event.get('discovery_job', {})
            cost_analysis = event.get('cost_analysis', {})
            
            # Get totals from discovery and cost analysis
            total_discovered = discovery_job.get('summary', {}).get('total_gp2_volumes', 0)
            total_savings = cost_analysis.get('summary', {}).get('total_savings_monthly', 0)
            
            # Read migration counts from DynamoDB
            total_migrated = 0
            total_failed = 0
            if job_id:
                try:
                    dynamodb = boto3.resource('dynamodb', region_name=os.environ.get('AWS_REGION', 'us-east-1'))
                    jobs_table = dynamodb.Table(os.environ.get('JOBS_TABLE', 'ebs-migration-jobs'))
                    response = jobs_table.get_item(Key={'job_id': job_id})
                    if 'Item' in response:
                        item = response['Item']
                        total_migrated = int(item.get('migrated_count', 0))
                        total_failed = int(item.get('failed_count', 0))
                except Exception as e:
                    logger.warning(f"Failed to read migration counts from DynamoDB: {e}")
            
            # Build failures.csv path if failures exist
            failures_csv_path = None
            if total_failed > 0 and job_id:
                failures_csv_path = f"s3://{orchestrator.s3_bucket}/ebs-migrations/{job_id}/failures.csv"
            
            workflow_summary = {
                'workflow_summary': {
                    'execution_timestamp': datetime.utcnow().isoformat(),
                    'total_volumes_discovered': total_discovered,
                    'total_approved_for_migration': total_discovered,
                    'total_rejected': 0,
                    'total_successfully_migrated': total_migrated,
                    'total_failed_migrations': total_failed,
                    'total_skipped_migrations': 0,
                    'migration_success_rate': (total_migrated / total_discovered * 100) if total_discovered > 0 else 0,
                    'total_monthly_savings_potential': total_savings,
                    'annual_savings_potential': total_savings * 12
                },
                'migration_results': {'us-east-1': {'failures_csv': failures_csv_path}} if failures_csv_path else {}
            }
            
            logger.info(f"Notification summary: {total_discovered} discovered, {total_migrated} migrated, {total_failed} failed")
            
            # Send notification
            orchestrator.send_workflow_notifications(workflow_summary)
            
            return {
                'statusCode': 200,
                'body': json.dumps({'status': 'notification_sent', 'job_id': job_id})
            }
        
        elif execution_mode == 'complete_workflow':
            # Check if we have existing discovery and cost analysis data from Step Functions
            discovery_job = event.get('discovery_job')
            cost_analysis = event.get('cost_analysis')
            
            if discovery_job and cost_analysis:
                # Use existing data from Step Functions workflow
                result = orchestrator.execute_workflow_with_existing_data(
                    discovery_job, cost_analysis, dry_run, auto_approve
                )
            else:
                # Execute complete end-to-end workflow (standalone mode)
                result = orchestrator.execute_complete_workflow(
                    regions, tag_filters, skip_root, use_ssm, dry_run, auto_approve
                )
        elif execution_mode == 'discovery_only':
            # Discovery only
            result = orchestrator.discover_volumes(regions, tag_filters, skip_root, use_ssm)
        elif execution_mode == 'cost_analysis_only':
            # Cost analysis for provided volumes
            volumes = event.get('volumes', [])
            result = orchestrator.analyze_costs(volumes)
        else:
            return {
                'statusCode': 400,
                'body': json.dumps({'error': f'Unknown execution mode: {execution_mode}'})
            }
        
        return {
            'statusCode': 200,
            'body': json.dumps(result, default=str)
        }
        
    except Exception as e:
        logger.error(f"Workflow orchestration failed: {str(e)}")
        return {
            'statusCode': 500,
            'body': json.dumps({
                'error': str(e),
                'timestamp': datetime.utcnow().isoformat()
            })
        }