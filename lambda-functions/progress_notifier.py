#!/usr/bin/env python3
"""
EBS Migration Progress Notifier Lambda Function
Sends periodic progress updates during long-running migrations
Triggered by EventBridge Scheduler every 30 minutes
"""

import json
import boto3
import logging
import os
from datetime import datetime, timedelta
from typing import Dict, List
from ebs_migration_shared import EBSMigrationShared

logger = logging.getLogger()
logger.setLevel(logging.INFO)

class ProgressNotifier:
    """Sends progress updates during EBS migration jobs"""
    
    def __init__(self):
        self.shared = EBSMigrationShared()
        _region = os.environ.get('AWS_REGION', 'us-east-1')
        self.dynamodb = boto3.resource('dynamodb', region_name=_region)
        self.job_status_table = self.dynamodb.Table(os.environ.get('JOBS_TABLE', 'ebs-migration-jobs'))
        self.completion_table = self.dynamodb.Table(os.environ.get('COMPLETION_TRACKING_TABLE', 'ebs-volume-completion-tracking'))
        self.sns_client = boto3.client('sns', region_name=_region)
        self.scheduler_client = boto3.client('scheduler', region_name=_region)
    
    def send_progress_update(self, job_id: str) -> Dict:
        """Send progress update for a migration job"""
        try:
            # Get job status
            job_response = self.job_status_table.get_item(Key={'job_id': job_id})
            if 'Item' not in job_response:
                logger.warning(f"Job {job_id} not found")
                return {'status': 'job_not_found'}
            
            job_status = job_response['Item']
            
            # Check if job is already completed
            if job_status.get('job_status') == 'completed':
                logger.info(f"Job {job_id} already completed, cancelling progress updates")
                self.cancel_progress_scheduler(job_id)
                return {'status': 'job_completed'}
            
            # Get progress details
            total_volumes = int(job_status.get('total_volumes', 0))
            completed_volumes = int(job_status.get('completed_volumes', 0))
            failed_volumes = int(job_status.get('failed_volumes', 0))
            teams_notified = job_status.get('teams_notified', set())
            created_at = job_status.get('created_at', '')
            last_update = job_status.get('last_progress_update', '')
            
            # Check for stalled migration
            if self.is_migration_stalled(last_update, completed_volumes, failed_volumes):
                self.send_stalled_alert(job_id, job_status)
                return {'status': 'stalled_alert_sent'}
            
            # Calculate progress
            progress_percent = ((completed_volumes + failed_volumes) / total_volumes * 100) if total_volumes > 0 else 0
            
            # Get team progress breakdown
            team_progress = self.get_team_progress(job_id)
            
            # Estimate completion time
            estimated_completion = self.estimate_completion_time(created_at, completed_volumes, failed_volumes, total_volumes)
            
            # Send progress update
            subject = f"EBS Migration Progress Update - {progress_percent:.0f}% Complete"
            message = self.build_progress_message(
                job_id, total_volumes, completed_volumes, failed_volumes, 
                progress_percent, team_progress, estimated_completion, created_at
            )
            
            topic_arn = self.get_main_topic_arn()
            if topic_arn:
                self.sns_client.publish(
                    TopicArn=topic_arn,
                    Subject=subject,
                    Message=message
                )
                logger.info(f"Sent progress update for job {job_id}: {progress_percent:.0f}% complete")
            
            # Update last progress update time
            self.job_status_table.update_item(
                Key={'job_id': job_id},
                UpdateExpression='SET last_progress_update = :now',
                ExpressionAttributeValues={':now': datetime.utcnow().isoformat()}
            )
            
            return {
                'status': 'progress_sent',
                'progress_percent': progress_percent,
                'completed': completed_volumes,
                'total': total_volumes
            }
            
        except Exception as e:
            logger.error(f"Error sending progress update for job {job_id}: {e}")
            return {'status': 'error', 'error': str(e)}
    
    def get_team_progress(self, job_id: str) -> Dict:
        """Get progress breakdown by team"""
        try:
            # Get all completion records for this job
            response = self.completion_table.query(
                KeyConditionExpression='job_id = :job_id',
                ExpressionAttributeValues={':job_id': job_id}
            )
            
            team_stats = {}
            for item in response['Items']:
                team = item.get('team', 'Unknown')
                state = item.get('final_state', 'unknown')
                
                if team not in team_stats:
                    team_stats[team] = {'completed': 0, 'failed': 0, 'total': 0}
                
                team_stats[team]['total'] += 1
                if state == 'completed':
                    team_stats[team]['completed'] += 1
                elif state == 'failed':
                    team_stats[team]['failed'] += 1
            
            return team_stats
            
        except Exception as e:
            logger.error(f"Error getting team progress: {e}")
            return {}
    
    def estimate_completion_time(self, created_at: str, completed: int, failed: int, total: int) -> str:
        """Estimate when migration will complete based on current progress"""
        try:
            if not created_at or (completed + failed) == 0:
                return "Unknown"
            
            start_time = datetime.fromisoformat(created_at.replace('Z', '+00:00'))
            now = datetime.utcnow()
            elapsed_hours = (now - start_time).total_seconds() / 3600
            
            processed = completed + failed
            remaining = total - processed
            
            if remaining <= 0:
                return "Complete"
            
            # Calculate rate (volumes per hour)
            rate = processed / elapsed_hours if elapsed_hours > 0 else 0
            
            if rate <= 0:
                return "Unknown"
            
            # Estimate remaining time
            remaining_hours = remaining / rate
            
            if remaining_hours < 1:
                return f"{int(remaining_hours * 60)} minutes"
            elif remaining_hours < 24:
                return f"{remaining_hours:.1f} hours"
            else:
                return f"{remaining_hours/24:.1f} days"
                
        except Exception:
            return "Unknown"
    
    def build_progress_message(self, job_id: str, total: int, completed: int, failed: int, 
                             progress_percent: float, team_progress: Dict, estimated_completion: str, created_at: str) -> str:
        """Build progress update message"""
        
        duration = self.calculate_duration(created_at)
        
        message = f"""EBS GP2 to GP3 Migration Progress Update

Job ID: {job_id}
Overall Progress: {completed + failed}/{total} volumes ({progress_percent:.0f}%)

Status:
- Successfully completed: {completed} volumes
- Failed: {failed} volumes  
- Remaining: {total - completed - failed} volumes

Duration: {duration}
Estimated completion: {estimated_completion}

"""
        
        # Add team breakdown if available
        if team_progress:
            message += "Team Progress:\n"
            for team, stats in team_progress.items():
                team_total = stats['total']
                team_completed = stats['completed']
                team_failed = stats['failed']
                team_percent = (team_completed + team_failed) / team_total * 100 if team_total > 0 else 0
                
                if team_percent >= 100:
                    status = "✅ Complete"
                elif team_percent > 0:
                    status = f"🔄 {team_percent:.0f}% ({team_completed + team_failed}/{team_total})"
                else:
                    status = "⏳ Pending"
                
                message += f"- {team}: {status}\n"
            
            message += "\n"
        
        message += f"""Update Time: {datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S UTC')}

This is an automated progress update. You will receive the final completion summary when all volumes finish migrating.
"""
        
        return message
    
    def is_migration_stalled(self, last_update: str, completed: int, failed: int) -> bool:
        """Check if migration appears to be stalled"""
        try:
            if not last_update:
                return False
            
            last_update_time = datetime.fromisoformat(last_update.replace('Z', '+00:00'))
            now = datetime.utcnow()
            hours_since_update = (now - last_update_time).total_seconds() / 3600
            
            # Consider stalled if no progress for 2 hours and we have some volumes processed
            return hours_since_update >= 2 and (completed + failed) > 0
            
        except Exception:
            return False
    
    def send_stalled_alert(self, job_id: str, job_status: Dict):
        """Send alert when migration appears stalled"""
        try:
            total_volumes = int(job_status.get('total_volumes', 0))
            completed_volumes = int(job_status.get('completed_volumes', 0))
            failed_volumes = int(job_status.get('failed_volumes', 0))
            
            subject = f"EBS Migration Alert - Possible Stall Detected"
            message = f"""EBS Migration Stall Alert

Job ID: {job_id}
Status: No progress detected for 2+ hours

Current Progress:
- Completed: {completed_volumes}/{total_volumes} volumes
- Failed: {failed_volumes} volumes
- Remaining: {total_volumes - completed_volumes - failed_volumes} volumes

Possible Causes:
- Large volumes taking longer than expected
- AWS service issues
- Volume modification limits reached

Recommended Actions:
1. Check AWS Console for volume modification status
2. Review CloudWatch logs for errors
3. Verify service quotas and limits
4. Consider manual intervention if needed

Alert Time: {datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S UTC')}
"""
            
            topic_arn = self.get_main_topic_arn()
            if topic_arn:
                self.sns_client.publish(
                    TopicArn=topic_arn,
                    Subject=subject,
                    Message=message
                )
                logger.warning(f"Sent stall alert for job {job_id}")
                
        except Exception as e:
            logger.error(f"Error sending stall alert: {e}")
    
    def cancel_progress_scheduler(self, job_id: str):
        """Cancel progress update scheduler"""
        try:
            schedule_name = f"ebs-migration-progress-{job_id}"
            self.scheduler_client.delete_schedule(Name=schedule_name)
            logger.info(f"Cancelled progress scheduler for job {job_id}")
        except Exception as e:
            logger.warning(f"Could not cancel progress scheduler: {e}")
    
    def get_main_topic_arn(self) -> str:
        """Get main SNS topic ARN"""
        import os
        return os.environ.get('SNS_TOPIC_ARN', '')
    
    def calculate_duration(self, created_at: str) -> str:
        """Calculate human-readable duration"""
        try:
            if not created_at:
                return "Unknown"
            
            start_time = datetime.fromisoformat(created_at.replace('Z', '+00:00'))
            end_time = datetime.utcnow()
            duration = end_time - start_time
            
            hours = int(duration.total_seconds() // 3600)
            minutes = int((duration.total_seconds() % 3600) // 60)
            
            if hours > 0:
                return f"{hours} hours {minutes} minutes"
            else:
                return f"{minutes} minutes"
                
        except Exception:
            return "Unknown"


def lambda_handler(event, context):
    """Lambda handler for progress notifications"""
    try:
        notifier = ProgressNotifier()
        
        # Extract job_id from EventBridge Scheduler event
        job_id = event.get('job_id')
        if not job_id:
            # Try to extract from scheduler event detail
            detail = event.get('detail', {})
            job_id = detail.get('job_id')
        
        if not job_id:
            logger.error(f"No job_id found in event: {event}")
            return {
                'statusCode': 400,
                'body': json.dumps({'error': 'job_id required'})
            }
        
        result = notifier.send_progress_update(job_id)
        
        return {
            'statusCode': 200,
            'body': json.dumps(result)
        }
        
    except Exception as e:
        logger.error(f"Progress notification failed: {e}")
        return {
            'statusCode': 500,
            'body': json.dumps({'error': str(e)})
        }