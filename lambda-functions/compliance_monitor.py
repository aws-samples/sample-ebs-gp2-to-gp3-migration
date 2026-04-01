#!/usr/bin/env python3
"""
EBS Compliance Monitor Lambda Function
Combines AWS Config rule logic and compliance monitoring from Blog 2
Provides governance and policy enforcement for GP2 prevention
"""

import json
import boto3
import logging
import os
from typing import Dict, List, Optional
from datetime import datetime

logger = logging.getLogger()
logger.setLevel(logging.INFO)

class ComplianceMonitor:
    def __init__(self, region: str = None):
        self.region = region or os.environ.get('AWS_REGION', 'us-east-1')
        self.config_client = boto3.client('config', region_name=region)
        self.ec2_client = boto3.client('ec2', region_name=region)
        self.organizations_client = boto3.client('organizations', region_name='us-east-1')
        self.sns_client = boto3.client('sns', region_name=region)

    def evaluate_gp2_compliance(self, configuration_item: Dict) -> Dict:
        """
        AWS Config rule evaluation for GP2 volumes (from Blog 2 config-rule-gp2-check.py)
        """
        if configuration_item['resourceType'] != 'AWS::EC2::Volume':
            return {
                'ComplianceType': 'NOT_APPLICABLE',
                'Annotation': 'Resource is not an EBS volume'
            }
        
        volume_config = configuration_item['configuration']
        volume_id = configuration_item['resourceId']
        
        # Handle deleted resources
        if volume_config is None or configuration_item.get('configurationItemStatus') == 'ResourceDeleted':
            return {
                'ComplianceType': 'NOT_APPLICABLE',
                'ComplianceResourceType': configuration_item['resourceType'],
                'ComplianceResourceId': volume_id,
                'Annotation': f'Volume {volume_id} has been deleted',
                'OrderingTimestamp': configuration_item['configurationItemCaptureTime']
            }
        
        volume_type = volume_config.get('volumeType')
        
        if volume_type == 'gp2':
            return {
                'ComplianceType': 'NON_COMPLIANT',
                'ComplianceResourceType': configuration_item['resourceType'],
                'ComplianceResourceId': volume_id,
                'Annotation': f'Volume {volume_id} is using deprecated gp2 type. Should be migrated to gp3.',
                'OrderingTimestamp': configuration_item['configurationItemCaptureTime']
            }
        else:
            return {
                'ComplianceType': 'COMPLIANT',
                'ComplianceResourceType': configuration_item['resourceType'],
                'ComplianceResourceId': volume_id,
                'Annotation': f'Volume {volume_id} is using approved volume type: {volume_type}',
                'OrderingTimestamp': configuration_item['configurationItemCaptureTime']
            }

    def check_scp_compliance(self) -> Dict:
        """
        Check if GP2 prevention SCP is properly deployed
        """
        try:
            # List all SCPs in the organization
            response = self.organizations_client.list_policies(Filter='SERVICE_CONTROL_POLICY')
            
            gp2_prevention_policies = []
            for policy in response['Policies']:
                policy_detail = self.organizations_client.describe_policy(PolicyId=policy['Id'])
                policy_content = json.loads(policy_detail['Policy']['Content'])
                
                # Check if policy contains GP2 restrictions
                for statement in policy_content.get('Statement', []):
                    if (statement.get('Effect') == 'Deny' and 
                        'ec2:CreateVolume' in statement.get('Action', []) and
                        statement.get('Condition', {}).get('StringEquals', {}).get('ec2:VolumeType') == 'gp2'):
                        gp2_prevention_policies.append({
                            'PolicyId': policy['Id'],
                            'PolicyName': policy['Name'],
                            'Status': 'Active'
                        })
            
            return {
                'scp_compliance': True if gp2_prevention_policies else False,
                'policies_found': len(gp2_prevention_policies),
                'policies': gp2_prevention_policies
            }
            
        except Exception as e:
            logger.warning(f"SCP compliance check failed: {e}")
            return {
                'scp_compliance': False,
                'error': str(e),
                'policies_found': 0,
                'policies': []
            }

    def scan_gp2_violations(self) -> Dict:
        """
        Scan for GP2 volumes that violate compliance policies
        """
        try:
            # Get all GP2 volumes
            response = self.ec2_client.describe_volumes(
                Filters=[{'Name': 'volume-type', 'Values': ['gp2']}]
            )
            
            violations = []
            for volume in response['Volumes']:
                # Check if volume was created recently (potential policy bypass)
                create_time = volume['CreateTime']
                if create_time.tzinfo is None:
                    create_time = create_time.replace(tzinfo=datetime.now().astimezone().tzinfo)
                
                hours_since_creation = (datetime.now(create_time.tzinfo) - create_time).total_seconds() / 3600
                
                violation = {
                    'VolumeId': volume['VolumeId'],
                    'Size': volume['Size'],
                    'State': volume['State'],
                    'CreateTime': volume['CreateTime'].isoformat(),
                    'HoursSinceCreation': round(hours_since_creation, 2),
                    'AvailabilityZone': volume['AvailabilityZone'],
                    'Encrypted': volume['Encrypted'],
                    'Tags': volume.get('Tags', [])
                }
                
                # Check if attached to instance
                if volume['Attachments']:
                    violation['AttachedTo'] = volume['Attachments'][0]['InstanceId']
                    violation['Device'] = volume['Attachments'][0]['Device']
                
                violations.append(violation)
            
            return {
                'total_violations': len(violations),
                'violations': violations,
                'scan_timestamp': datetime.utcnow().isoformat()
            }
            
        except Exception as e:
            logger.error(f"GP2 violation scan failed: {e}")
            return {
                'total_violations': 0,
                'violations': [],
                'error': str(e),
                'scan_timestamp': datetime.utcnow().isoformat()
            }

    def generate_compliance_report(self) -> Dict:
        """
        Generate comprehensive compliance report
        """
        # Check SCP compliance
        scp_status = self.check_scp_compliance()
        
        # Scan for violations
        violations = self.scan_gp2_violations()
        
        # Calculate compliance metrics
        total_volumes = len(violations['violations'])
        
        # Get total EBS volumes for compliance percentage
        try:
            all_volumes = self.ec2_client.describe_volumes()
            total_ebs_volumes = len(all_volumes['Volumes'])
            compliance_percentage = ((total_ebs_volumes - total_volumes) / total_ebs_volumes * 100) if total_ebs_volumes > 0 else 100
        except Exception:
            total_ebs_volumes = 0
            compliance_percentage = 0
        
        return {
            'compliance_summary': {
                'region': self.region,
                'total_ebs_volumes': total_ebs_volumes,
                'gp2_violations': total_volumes,
                'compliance_percentage': round(compliance_percentage, 2),
                'scp_protection_enabled': scp_status['scp_compliance']
            },
            'scp_status': scp_status,
            'violations': violations,
            'recommendations': self._generate_recommendations(scp_status, violations),
            'report_timestamp': datetime.utcnow().isoformat()
        }

    def _generate_recommendations(self, scp_status: Dict, violations: Dict) -> List[str]:
        """
        Generate compliance recommendations
        """
        recommendations = []
        
        if not scp_status['scp_compliance']:
            recommendations.append("Deploy GP2 prevention SCP to prevent future GP2 volume creation")
        
        if violations['total_violations'] > 0:
            recommendations.append(f"Migrate {violations['total_violations']} existing GP2 volumes to GP3")
            
            # Check for recent violations
            recent_violations = [v for v in violations['violations'] if v['HoursSinceCreation'] < 24]
            if recent_violations:
                recommendations.append(f"Investigate {len(recent_violations)} GP2 volumes created in last 24 hours - possible policy bypass")
        
        if violations['total_violations'] == 0 and scp_status['scp_compliance']:
            recommendations.append("Compliance status: EXCELLENT - No violations found and SCP protection active")
        
        return recommendations


def lambda_handler(event, context):
    """
    Lambda handler for compliance monitoring requests
    """
    try:
        logger.info(f"Received event: {json.dumps(event)}")
        
        # Detect if this is a Config compliance change event from EventBridge
        if event.get('source') == 'aws.config' and event.get('detail-type') == 'Config Rules Compliance Change':
            # Queue notification to DynamoDB for batch processing
            detail = event.get('detail', {})
            resource_id = detail.get('resourceId', 'unknown')
            aws_region = detail.get('awsRegion', os.environ.get('AWS_REGION', 'us-east-1'))
            compliance_type = detail.get('newEvaluationResult', {}).get('complianceType', 'UNKNOWN')
            
            if compliance_type == 'NON_COMPLIANT':
                import time
                table_name = os.environ.get('PENDING_NOTIFICATIONS_TABLE')
                if table_name:
                    dynamodb = boto3.resource('dynamodb', region_name=aws_region)
                    table = dynamodb.Table(table_name)
                    table.put_item(
                        Item={
                            'volume_id': resource_id,
                            'region': aws_region,
                            'detected_time': int(time.time()),
                            'ttl': int(time.time()) + 604800  # 7 days
                        }
                    )
                    logger.info(f"Queued notification for {resource_id}")
                
                return {
                    'statusCode': 200,
                    'body': json.dumps({'message': 'Notification queued', 'resourceId': resource_id})
                }
        
        # Detect if this is a Config rule evaluation
        elif 'invokingEvent' in event and 'resultToken' in event:
            # AWS Config rule evaluation
            region = event.get('awsRegion', os.environ.get('AWS_REGION', 'us-east-1'))
            monitor = ComplianceMonitor(region)
            
            invoking_event = json.loads(event['invokingEvent'])
            configuration_item = invoking_event['configurationItem']
            evaluation = monitor.evaluate_gp2_compliance(configuration_item)
            
            # Submit evaluation to AWS Config
            monitor.config_client.put_evaluations(
                Evaluations=[evaluation],
                ResultToken=event['resultToken']
            )
            
            logger.info(f"Config evaluation submitted: {evaluation['ComplianceType']} for {configuration_item.get('resourceId')}")
            
            return {
                'statusCode': 200,
                'body': json.dumps({
                    'evaluation': evaluation,
                    'timestamp': datetime.utcnow().isoformat()
                })
            }
        
        # Handle other actions
        region = event.get('region', os.environ.get('AWS_REGION', 'us-east-1'))
        action = event.get('action', 'compliance_report')
        monitor = ComplianceMonitor(region)
        
        if action == 'compliance_report':
            # Generate compliance report
            report = monitor.generate_compliance_report()
            return {
                'statusCode': 200,
                'body': json.dumps(report, default=str)
            }
        
        elif action == 'scp_check':
            # Check SCP compliance only
            scp_status = monitor.check_scp_compliance()
            return {
                'statusCode': 200,
                'body': json.dumps(scp_status)
            }
        
        elif action == 'send_batch_notification':
            # Scheduled batch notification
            import time
            table_name = os.environ.get('PENDING_NOTIFICATIONS_TABLE')
            sns_topic = os.environ.get('SNS_TOPIC_ARN')
            
            if not table_name or not sns_topic:
                return {'statusCode': 400, 'body': json.dumps({'error': 'Missing configuration'})}
            
            dynamodb = boto3.resource('dynamodb', region_name=region)
            table = dynamodb.Table(table_name)
            
            # Scan pending notifications
            response = table.scan()
            items = response.get('Items', [])
            
            if not items:
                logger.info("No pending notifications")
                return {'statusCode': 200, 'body': json.dumps({'message': 'No notifications'})}
            
            # Group by region
            by_region = {}
            for item in items:
                r = item['region']
                if r not in by_region:
                    by_region[r] = []
                by_region[r].append(item['volume_id'])
            
            # Build email
            message = f"GP2 Volumes Detected ({len(items)} total)\n\n"
            for r, volumes in by_region.items():
                message += f"{r}: {len(volumes)} volumes\n"
                for vol in volumes[:10]:
                    message += f"  - {vol}\n"
                if len(volumes) > 10:
                    message += f"  ... and {len(volumes) - 10} more\n"
                message += "\n"
            
            # Add remediation instructions
            message += "To remediate these volumes, run the migration workflow:\n\n"
            message += "aws stepfunctions start-execution \\\n"
            message += "  --state-machine-arn arn:aws:states:REGION:ACCOUNT:stateMachine:EBS-GP2-GP3-Complete-Migration-Workflow \\\n"
            message += "  --input '{\"all_regions\":true,\"skip_root\":true,\"dry_run\":false}' \\\n"
            message += "  --region REGION\n\n"
            message += "Replace REGION and ACCOUNT with your values.\n"
            message += "Or visit the Step Functions console: https://console.aws.amazon.com/states"
            
            # Send email
            sns_client = boto3.client('sns', region_name=region)
            sns_client.publish(
                TopicArn=sns_topic,
                Subject=f'GP2 Compliance Alert - {len(items)} Volumes',
                Message=message
            )
            logger.info(f"Batch notification sent for {len(items)} volumes")
            
            # Clear table
            with table.batch_writer() as batch:
                for item in items:
                    batch.delete_item(Key={'volume_id': item['volume_id']})
            
            return {
                'statusCode': 200,
                'body': json.dumps({'volumes_notified': len(items), 'regions': list(by_region.keys())})
            }
        
        else:
            return {
                'statusCode': 400,
                'body': json.dumps({'error': f'Unknown action: {action}'})
            }
        
    except Exception as e:
        logger.error(f"Compliance monitoring failed: {str(e)}")
        return {
            'statusCode': 500,
            'body': json.dumps({
                'error': str(e),
                'timestamp': datetime.utcnow().isoformat()
            })
        }