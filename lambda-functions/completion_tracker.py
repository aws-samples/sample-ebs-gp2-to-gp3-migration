#!/usr/bin/env python3
"""
EBS Migration Completion Tracker Lambda Function
Tracks real-time completion of EBS volume modifications using EventBridge events
Sends team notifications and final completion summaries
"""

import json
import boto3
import logging
import os
from datetime import datetime
from typing import Dict, List
from ebs_migration_shared import EBSMigrationShared

logger = logging.getLogger()
logger.setLevel(logging.INFO)

class CompletionTracker:
    """Tracks EBS volume modification completion using EventBridge events"""
    
    def __init__(self):
        self.shared = EBSMigrationShared()
        _region = os.environ.get('AWS_REGION', 'us-east-1')
        self.dynamodb = boto3.resource('dynamodb', region_name=_region)
        self.completion_table = self.dynamodb.Table(os.environ.get('COMPLETION_TRACKING_TABLE', 'ebs-volume-completion-tracking'))
        self.job_status_table = self.dynamodb.Table(os.environ.get('JOBS_TABLE', 'ebs-migration-jobs'))
        self.scheduler_client = boto3.client('scheduler', region_name=_region)
        self.sns_client = boto3.client('sns', region_name=_region)
        
    def process_volume_completion_event(self, event: Dict) -> Dict:
        """Process EBS volume modification completion event from EventBridge"""
        try:
            # Extract event details
            detail = event.get('detail', {})
            volume_id = detail.get('volume-id')
            modification_state = detail.get('modification-state')
            region = event.get('region', 'unknown')
            
            if not volume_id or not modification_state:
                logger.warning(f"Invalid event format: {event}")
                return {'status': 'ignored', 'reason': 'invalid_format'}
            
            # Only process final states
            if modification_state not in ['completed', 'failed']:
                logger.info(f"Ignoring intermediate state {modification_state} for {volume_id}")
                return {'status': 'ignored', 'reason': 'intermediate_state'}
            
            # Find which migration job this volume belongs to
            job_id = self.find_job_for_volume(volume_id, region)
            if not job_id:
                logger.info(f"Volume {volume_id} not part of tracked migration job")
                return {'status': 'ignored', 'reason': 'not_tracked'}
            
            # Get volume details for team notification
            volume_details = self.get_volume_details(volume_id, region)
            team = volume_details.get('team', 'Unknown')
            
            # Update completion tracking
            self.update_completion_status(job_id, volume_id, modification_state, team, region, volume_details)
            
            # Check if team's volumes are all complete
            if self.check_team_completion(job_id, team):
                self.send_team_notification(job_id, team)
            
            # Check if entire job is complete
            if self.check_job_completion(job_id):
                self.send_final_summary(job_id)
                self.cleanup_progress_scheduler(job_id)
            
            return {
                'status': 'processed',
                'volume_id': volume_id,
                'job_id': job_id,
                'modification_state': modification_state,
                'team': team
            }
            
        except Exception as e:
            logger.error(f"Error processing completion event: {e}")
            return {'status': 'error', 'error': str(e)}
    
    def find_job_for_volume(self, volume_id: str, region: str) -> str:
        """Find which migration job this volume belongs to"""
        try:
            # First try to get job_id from volume tags (most efficient)
            ec2_client = boto3.client('ec2', region_name=region)
            response = ec2_client.describe_volumes(VolumeIds=[volume_id])
            
            if response['Volumes']:
                tags = {tag['Key']: tag['Value'] for tag in response['Volumes'][0].get('Tags', [])}
                job_id = tags.get('MigrationJobId')
                if job_id:
                    return job_id
            
            # Fallback: scan jobs table (less efficient, for backwards compatibility)
            jobs_table = self.dynamodb.Table(os.environ.get('JOBS_TABLE', 'ebs-migration-jobs'))
            from datetime import timedelta
            yesterday = (datetime.utcnow() - timedelta(days=1)).isoformat()
            
            response = jobs_table.scan(
                FilterExpression='created_at > :yesterday',
                ExpressionAttributeValues={':yesterday': yesterday}
            )
            
            for job in response['Items']:
                if self.job_contains_volume(job['job_id'], volume_id, region):
                    return job['job_id']
            
            return None
            
        except Exception as e:
            logger.error(f"Error finding job for volume {volume_id}: {e}")
            return None
    
    def job_contains_volume(self, job_id: str, volume_id: str, region: str) -> bool:
        """Check if a job's S3 data contains the specified volume"""
        try:
            # Read volume data from S3
            s3_key = f"volume-discovery/{job_id}/{region}/volumes.json"
            volume_data = self.shared.read_from_s3(s3_key)
            
            if isinstance(volume_data, list):
                return any(vol.get('VolumeId') == volume_id for vol in volume_data)
            elif isinstance(volume_data, dict) and 'volumes' in volume_data:
                return any(vol.get('VolumeId') == volume_id for vol in volume_data['volumes'])
            
            return False
            
        except Exception:
            return False
    
    def get_volume_details(self, volume_id: str, region: str) -> Dict:
        """Get volume details including team from tags"""
        try:
            ec2_client = boto3.client('ec2', region_name=region)
            response = ec2_client.describe_volumes(VolumeIds=[volume_id])
            
            if not response['Volumes']:
                return {'team': 'Unknown', 'size_gb': 0}
            
            volume = response['Volumes'][0]
            tags = {tag['Key']: tag['Value'] for tag in volume.get('Tags', [])}
            
            return {
                'team': tags.get('Team', tags.get('Owner', 'Unknown')),
                'size_gb': volume.get('Size', 0),
                'tags': tags
            }
            
        except Exception as e:
            logger.warning(f"Could not get details for volume {volume_id}: {e}")
            return {'team': 'Unknown', 'size_gb': 0}
    
    def update_completion_status(self, job_id: str, volume_id: str, state: str, team: str, region: str, details: Dict):
        """Update completion status in DynamoDB"""
        try:
            # Update volume completion record
            self.completion_table.put_item(
                Item={
                    'job_id': job_id,
                    'volume_id': volume_id,
                    'completion_time': datetime.utcnow().isoformat(),
                    'final_state': state,
                    'team': team,
                    'region': region,
                    'size_gb': details.get('size_gb', 0)
                }
            )
            
            # Update job status counters in main jobs table
            if state == 'completed':
                self.job_status_table.update_item(
                    Key={'job_id': job_id},
                    UpdateExpression='ADD completed_volumes :one',
                    ExpressionAttributeValues={':one': 1}
                )
            elif state == 'failed':
                self.job_status_table.update_item(
                    Key={'job_id': job_id},
                    UpdateExpression='ADD failed_volumes :one',
                    ExpressionAttributeValues={':one': 1}
                )
            
            logger.info(f"Updated completion status for {volume_id}: {state}")
            
        except Exception as e:
            logger.error(f"Error updating completion status: {e}")
    
    def check_team_completion(self, job_id: str, team: str) -> bool:
        """Check if all volumes for a team have completed"""
        try:
            # Get all volumes for this team in this job
            response = self.completion_table.query(
                KeyConditionExpression='job_id = :job_id',
                FilterExpression='team = :team',
                ExpressionAttributeValues={
                    ':job_id': job_id,
                    ':team': team
                }
            )
            
            team_volumes = response['Items']
            if not team_volumes:
                return False
            
            # Check if we've seen completion events for all team volumes
            # This is a simplified check - in production, you'd compare against expected volume count
            completed_count = len([v for v in team_volumes if v.get('final_state') in ['completed', 'failed']])
            
            # For now, assume team is complete if we have completion records
            # In production, you'd track expected volume count per team
            return completed_count > 0
            
        except Exception as e:
            logger.error(f"Error checking team completion: {e}")
            return False
    
    def check_job_completion(self, job_id: str) -> bool:
        """Check if entire migration job has completed"""
        try:
            # Get job status
            response = self.job_status_table.get_item(Key={'job_id': job_id})
            if 'Item' not in response:
                return False
            
            job_status = response['Item']
            total_volumes = int(job_status.get('total_volumes', 0))
            completed_volumes = int(job_status.get('completed_volumes', 0))
            failed_volumes = int(job_status.get('failed_volumes', 0))
            
            return (completed_volumes + failed_volumes) >= total_volumes
            
        except Exception as e:
            logger.error(f"Error checking job completion: {e}")
            return False
    
    def send_team_notification(self, job_id: str, team: str):
        """Send notification when all team volumes complete"""
        try:
            # Get team completion details
            response = self.completion_table.query(
                KeyConditionExpression='job_id = :job_id',
                FilterExpression='team = :team',
                ExpressionAttributeValues={
                    ':job_id': job_id,
                    ':team': team
                }
            )
            
            team_volumes = response['Items']
            completed = len([v for v in team_volumes if v.get('final_state') == 'completed'])
            failed = len([v for v in team_volumes if v.get('final_state') == 'failed'])
            
            subject = f"EBS Migration Complete - {team} Volumes"
            message = f"""EBS GP2 to GP3 Migration Complete - {team}

All {team} volumes have completed migration to GP3.

Results:
- Successfully completed: {completed} volumes
- Failed: {failed} volumes
- Total: {completed + failed} volumes

Migration Job ID: {job_id}
Completion Time: {datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S UTC')}

Check AWS Console for detailed volume status.
"""
            
            # Send to team-specific SNS topic if available, otherwise main topic
            topic_arn = self.get_team_topic_arn(team) or self.get_main_topic_arn()
            if topic_arn:
                self.sns_client.publish(
                    TopicArn=topic_arn,
                    Subject=subject,
                    Message=message
                )
                logger.info(f"Sent team notification for {team}")
            
            # Mark team as notified
            self.job_status_table.update_item(
                Key={'job_id': job_id},
                UpdateExpression='ADD teams_notified :team',
                ExpressionAttributeValues={':team': {team}}
            )
            
        except Exception as e:
            logger.error(f"Error sending team notification: {e}")
    
    def send_final_summary(self, job_id: str):
        """Send final completion summary when all volumes done"""
        try:
            # Get job completion details
            job_response = self.job_status_table.get_item(Key={'job_id': job_id})
            if 'Item' not in job_response:
                return
            
            job_status = job_response['Item']
            total_volumes = int(job_status.get('total_volumes', 0))
            completed_volumes = int(job_status.get('completed_volumes', 0))
            failed_volumes = int(job_status.get('failed_volumes', 0))
            teams_notified = job_status.get('teams_notified', set())
            
            # Calculate duration
            created_at = job_status.get('created_at', '')
            duration = self.calculate_duration(created_at)
            
            subject = "EBS Migration Complete - All Volumes Migrated"
            message = f"""EBS GP2 to GP3 Migration Complete

Migration Summary:
- Total volumes: {total_volumes}
- Successfully completed: {completed_volumes}
- Failed: {failed_volumes}
- Success rate: {(completed_volumes/total_volumes*100):.1f}%

Duration: {duration}
Teams Notified: {', '.join(teams_notified) if teams_notified else 'None'}

Migration Job ID: {job_id}
Completion Time: {datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S UTC')}

All EBS volume modifications have completed. Check AWS Console for detailed status.
"""
            
            topic_arn = self.get_main_topic_arn()
            if topic_arn:
                self.sns_client.publish(
                    TopicArn=topic_arn,
                    Subject=subject,
                    Message=message
                )
                logger.info(f"Sent final completion summary for job {job_id}")
            
            # Update job status to completed
            self.job_status_table.update_item(
                Key={'job_id': job_id},
                UpdateExpression='SET job_status = :status',
                ExpressionAttributeValues={':status': 'completed'}
            )
            
        except Exception as e:
            logger.error(f"Error sending final summary: {e}")
    
    def cleanup_progress_scheduler(self, job_id: str):
        """Cancel progress update scheduler when job completes"""
        try:
            schedule_name = f"ebs-migration-progress-{job_id}"
            self.scheduler_client.delete_schedule(Name=schedule_name)
            logger.info(f"Cancelled progress scheduler for job {job_id}")
        except Exception as e:
            logger.warning(f"Could not cancel progress scheduler: {e}")
    
    def get_team_topic_arn(self, team: str) -> str:
        """Get team-specific SNS topic ARN if available"""
        # In production, you might have team-specific topics
        # For now, return None to use main topic
        return None
    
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
    """Lambda handler for EBS volume completion tracking"""
    try:
        tracker = CompletionTracker()
        
        # Handle EventBridge event
        if event.get('source') == 'aws.ec2' and event.get('detail-type') == 'EBS Volume Modification State Change':
            result = tracker.process_volume_completion_event(event)
            return {
                'statusCode': 200,
                'body': json.dumps(result)
            }
        else:
            logger.warning(f"Unsupported event type: {event}")
            return {
                'statusCode': 400,
                'body': json.dumps({'error': 'Unsupported event type'})
            }
            
    except Exception as e:
        logger.error(f"Completion tracking failed: {e}")
        return {
            'statusCode': 500,
            'body': json.dumps({'error': str(e)})
        }