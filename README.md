# Automate EBS gp2 to gp3 Migration at Scale with AWS Step Functions and AWS Lambda

Automated serverless solution for migrating EBS GP2 volumes to GP3 at scale.

![Architecture Diagram](Blog%20Architecture%20Diagram.jpeg)

## What This Does

- Discovers GP2 volumes across AWS regions
- Calculates cost savings before migration
- Migrates volumes from GP2 to GP3 automatically
- Provides governance controls to prevent new GP2 creation
- Generates detailed reports and notifications

## Migration Behavior

**IOPS**: Matches GP2 baseline IOPS (minimum 3000 for GP3)
**Throughput**: Matches GP2 throughput (max 250 MiB/s)

*Note: GP3 supports up to 80,000 IOPS and 2,000 MiB/s, but this solution matches GP2 performance to maintain equivalent behavior. GP2 max throughput is 250 MiB/s.*

## Performance

*Results will vary based on your environment*
- **Volume Count**: Supports large-scale migrations across multiple regions
- **Execution Time**: Varies by volume count and regions
- **Cost Savings**: Up to 20% reduction per volume (depends on volume size, IOPS, and throughput requirements)

## Resources Created

**Migration Mode:**
- **Lambda Functions**: ebs-region-resolver, ebs-volume-discoverer, ebs-cost-analyzer, ebs-migration-orchestrator, ebs-workflow-orchestrator, ebs-output-formatter, ebs-csv-report-generator, ebs-completion-tracker, ebs-progress-notifier
- **Step Functions**: EBS-GP2-GP3-Complete-Migration-Workflow
- **DynamoDB Tables**: ebs-migration-jobs, ebs-volume-completion-tracking, ebs-volume-processing-state
- **S3 Buckets**: ebs-logs-111122223333-us-east-2, ebs-logs-access-111122223333-us-east-2 (access logging)
- **SNS Topics**: ebs-migration-notifications-STACK-NAME, ebs-migration-lambda-dlq-STACK-NAME (Lambda failures)
- **KMS Key**: Customer-managed key for encryption (DynamoDB, CloudWatch Logs, Lambda)
- **IAM Roles**: EBSMigrationLambdaRole-us-east-2, EBSRegionResolverRole-us-east-2

**Governance Mode:**
- **Lambda Function**: ebs-compliance-monitor
- **Config Rule**: ebs-gp2-compliance-check
- **Config Recorder**: ebs-volume-recorder
- **S3 Bucket**: ebs-config-111122223333-us-east-2
- **SNS Topic**: ebs-compliance-notifications-STACK-NAME
- **IAM Roles**: EBSComplianceRole-us-east-2, AWSConfigRole-us-east-2
- **DynamoDB Table**: ebs-pending-notifications

**SCP Mode:**
- **Organizations Policy**: PreventGP2VolumeCreation

## Requirements

- AWS CLI configured with administrator permissions
- Python 3.9+ and zip command
- Valid email addresses for notifications

## Deploy

**Note**: This solution deploys in a single region (us-east-2 by default) but can discover and migrate volumes across all AWS regions.

```bash
cd cloudformation
export NOTIFICATION_EMAIL="your-email@example.com"
export COMPLIANCE_EMAIL="compliance@example.com"
./deploy-complete.sh migration
```

## Deployment Modes

**⚠️ IMPORTANT**: Deployment modes are exclusive, not additive. Switching between subset modes will remove components from the previous mode.

| Mode | Description | Resources |
|------|-------------|-----------|
| `migration` | Migration workflow only | 9 Lambdas, Step Functions, DynamoDB, S3, SNS, KMS |
| `config` | AWS Config monitoring | Config rules, EventBridge, compliance Lambda |
| `scp` | Service Control Policy | Organizations SCP (requires admin) |
| `full` | Complete solution | All above resources |

**Safe upgrades:**
- `migration` → `full`: Adds governance/SCP components (no recreation)
- `config` → `full`: Adds migration/SCP components (no recreation)
- `scp` → `full`: Adds migration/governance components (no recreation)

**Destructive changes:**
- `migration` → `config`: Removes migration components
- Any subset → different subset: Removes previous components

**To add components without removal:**
```bash
# Upgrade from migration # EBS GP2 to GP3 Migration Solution

Enterprise-grade serverless solution for automated EBS GP2 to GP3 migration at scale with governance and compliance controls.

## Architecture

This solution uses Step Functions to orchestrate:
- **Discovery**: Find GP2 volumes across regions
- **Cost Analysis**: Calculate GP3 savings using AWS Pricing API  
- **Migration**: Convert GP2→GP3 with GP3 values equivalent to GP2 performance
- **Compliance**: Monitor and prevent future GP2 creation

Key components: 9 Lambda functions (migration), Step Functions, DynamoDB, S3, KMS, Config, SCP

## Prerequisites

- AWS CLI v2 installed and configured
- Admin IAM permissions for deployment
- Python 3.9+ (for deployment script)
- Management account access (for governance/SCP modes)

## Deployment

```bash
cd cloudformation
export NOTIFICATION_EMAIL=your-email@example.com
./deploy-complete.sh full
```

Deployment modes:
- `migration` - Migration workflow only
- `config` - Compliance monitoring only  
- `scp` - Prevention controls only
- `full` - Complete solution (default)

## Migration Process

1. **Discovery**: Scans specified regions for GP2 volumes
2. **Cost Analysis**: Calculates GP3 savings and optimal specs
3. **Validation**: Checks quotas and 6-hour cooldown periods
4. **Migration**: Submits modify-volume API calls in batches
5. **Monitoring**: Tracks completion via EventBridge events

**Important**: Migrations are asynchronous and take hours to complete.

## Deployment Examples

```bash
# Deploy migration workflow only
./deploy-complete.sh migration

# Deploy with governance (Config monitoring)
./deploy-complete.sh config

# Deploy with SCP prevention
./deploy-complete.sh scp

# Deploy complete solution
./deploy-complete.sh full
```

Or use CloudFormation directly:
```bash
aws cloudformation update-stack \
  --stack-name ebs-migration-complete-solution \
  --template-url https://BUCKET.s3.REGION.amazonaws.com/cloudformation/ebs-migration-solution-integrated.yaml \
  --parameters \
    ParameterKey=EnableMigration,ParameterValue=true \
    ParameterKey=EnableGovernance,ParameterValue=true \
    ParameterKey=EnableSCPDeployment,ParameterValue=true \
  --capabilities CAPABILITY_NAMED_IAM

# Or simply use full mode
./deploy-complete.sh full
```

## Usage Commands

### Test Run (No Changes Made)

**What to expect:**
- Discovers GP2 volumes across specified regions
- Calculates cost analysis and potential savings
- Generates CSV reports in S3: volume_summary.csv, regional_summary.csv, cost_analysis.csv, service_quotas.csv
- Sends email notification with cost analysis results
- No actual volume modifications performed

```bash
# Scan all regions
aws stepfunctions start-execution \
  --state-machine-arn arn:aws:states:REGION:ACCOUNT:stateMachine:EBS-GP2-GP3-Complete-Migration-Workflow \
  --input '{"all_regions":true,"skip_root":true,"dry_run":true}' \
  --region REGION

# Specific regions only
aws stepfunctions start-execution \
  --state-machine-arn arn:aws:states:REGION:ACCOUNT:stateMachine:EBS-GP2-GP3-Complete-Migration-Workflow \
  --input '{"regions":["us-east-1","us-east-2"],"skip_root":true,"dry_run":true}' \
  --region REGION

# Filter by tags
aws stepfunctions start-execution \
  --state-machine-arn arn:aws:states:REGION:ACCOUNT:stateMachine:EBS-GP2-GP3-Complete-Migration-Workflow \
  --input '{"all_regions":true,"skip_root":true,"dry_run":true,"tag_filters":[{"key":"Environment","value":"Production"}]}' \
  --region REGION
```

*Replace ACCOUNT and REGION with your values*

### Run Migration
```bash
# Migrate all GP2 volumes
aws stepfunctions start-execution \
  --state-machine-arn arn:aws:states:REGION:ACCOUNT:stateMachine:EBS-GP2-GP3-Complete-Migration-Workflow \
  --input '{"all_regions":true,"skip_root":true,"dry_run":false}' \
  --region REGION

# Migrate specific environment
aws stepfunctions start-execution \
  --state-machine-arn arn:aws:states:REGION:ACCOUNT:stateMachine:EBS-GP2-GP3-Complete-Migration-Workflow \
  --input '{"all_regions":true,"skip_root":true,"dry_run":false,"tag_filters":[{"key":"Environment","value":"Production"}]}' \
  --region REGION
```

### Check Status
```bash
# Check execution status
aws stepfunctions describe-execution \
  --execution-arn EXECUTION-ARN \
  --region REGION

# List recent runs
aws stepfunctions list-executions \
  --state-machine-arn arn:aws:states:REGION:ACCOUNT:stateMachine:EBS-GP2-GP3-Complete-Migration-Workflow \
  --region REGION
```

## Input Parameters

| Parameter | Type | Description | Example |
|-----------|------|-------------|---------|
| `all_regions` | boolean | Scan all AWS regions | `true` |
| `regions` | array | Specific regions to process | `["us-east-1","us-east-2"]` |
| `skip_root` | boolean | Skip root device volumes | `true` |
| `dry_run` | boolean | Discovery and cost analysis only | `true` |
| `tag_filters` | array | Filter volumes by tags (AND logic) | `[{"key":"Environment","value":"Production"}]` |

## Reports and Monitoring

### Get Reports
```bash
# Download all reports
aws s3 sync s3://ebs-logs-111122223333-us-east-2/ebs-migration-reports/ ./reports/ --region us-east-2

# View summary
aws s3 cp s3://ebs-logs-111122223333-us-east-2/ebs-migration-reports/LATEST/regional_summary.csv - --region us-east-2
```

### View Logs
```bash
# List log groups
aws logs describe-log-groups --log-group-name-prefix "/aws/lambda/ebs-" --region us-east-2

# Watch logs live
aws logs tail /aws/lambda/ebs-migration-orchestrator --follow --region us-east-2
```

## Notifications

**When you receive emails:**
- **Cost Analysis**: After discovery and cost calculation completes
- **Migration Progress**: During actual migrations (every 30 minutes for long-running jobs)
- **Migration Complete**: Final summary when migration finishes
- **Compliance Alerts**: When new GP2 volumes are created (governance mode)

**Email content includes:**
- Volume counts and regions processed
- Cost savings calculations
- Links to detailed CSV reports in S3
- Error details if any failures occur

**Important**: Check your email and confirm the SNS subscription after deployment.

## Compliance and Governance

### Check Compliance
```bash
# Generate compliance report
aws lambda invoke \
  --function-name ebs-compliance-monitor \
  --payload '{"action":"compliance_report","region":"REGION"}' \
  /tmp/compliance-report.json --region REGION

# Check SCP status
aws lambda invoke \
  --function-name ebs-compliance-monitor \
  --payload '{"action":"scp_check"}' \
  /tmp/scp-status.json --region REGION
```

**⚠️ Important**: AWS Config monitoring is region-specific. The config mode only monitors GP2 volumes in the deployment region. For multi-region compliance monitoring, deploy config mode in each region separately.

### Service Control Policy (SCP)

**⚠️ Important**: SCP only works in member accounts, NOT the root account.

**Deployment**:
```bash
./deploy-complete.sh scp
```

**⚠️ Manual Attachment Required**: The SCP is created but NOT automatically attached for safety.

**Steps to activate:**
1. Go to AWS Organizations console
2. Navigate to Policies → Service control policies  
3. Find policy: "PreventGP2VolumeCreation"
4. Click "Attach" and select target OUs (NOT the root)

**Or use CLI to attach:**
```bash
# List available OUs
aws organizations list-organizational-units-for-parent --parent-id r-ROOT-ID

# Attach SCP to specific OU
aws organizations attach-policy --policy-id p-POLICY-ID --target-id ou-OU-ID
```

**Test SCP** (should fail in member account):
```bash
aws ec2 create-volume --size 1 --volume-type gp2 --availability-zone REGION-a --region REGION
```

**Expected error when working:**
```
User is not authorized to perform: ec2:CreateVolume with an explicit deny in a service control policy
```

## Permissions Required

### Deployment Permissions (User/Role)
- **CloudFormation**: CreateStack, UpdateStack, DeleteStack, DescribeStacks
- **Lambda**: CreateFunction, UpdateFunctionCode, DeleteFunction
- **Step Functions**: CreateStateMachine, UpdateStateMachine
- **IAM**: CreateRole, AttachRolePolicy, CreatePolicy
- **EC2**: DescribeRegions, DescribeVolumes
- **S3**: CreateBucket, PutObject, PutBucketPolicy
- **SNS**: CreateTopic, Subscribe
- **DynamoDB**: CreateTable, DescribeTable
- **Organizations**: CreatePolicy, AttachPolicy (SCP mode only)
- **Config**: PutConfigurationRecorder, PutDeliveryChannel (governance mode)

### Runtime IAM Roles (Automatically Created)

**EBSMigrationLambdaRole-REGION:**
- EC2: DescribeVolumes, DescribeVolumesModifications, ModifyVolume, CreateTags, DescribeRegions
- Pricing: GetProducts
- ServiceQuotas: GetServiceQuota
- SNS: Publish (to migration topics)
- S3: GetObject, PutObject (to ebs-logs-* bucket)
- DynamoDB: PutItem, GetItem, UpdateItem, Query, Scan (migration tables)
- Lambda: InvokeFunction
- CloudWatch: PutMetricData

**EBSComplianceRole-REGION (Governance mode):**
- EC2: DescribeVolumes, DescribeVolumesModifications, ModifyVolume, CreateTags
- Config: PutEvaluations
- Organizations: ListPolicies, DescribePolicy
- SNS: Publish (to compliance topics)
- DynamoDB: PutItem, Scan, DeleteItem, BatchWriteItem (pending-notifications table)
- Lambda: InvokeFunction

**AWSConfigRole-REGION (Governance mode):**
- AWS managed policy: AWS_ConfigRole
- S3: PutObject, GetBucketVersioning (to ebs-config-* bucket)

## Solution Costs

**Estimated monthly operational cost**: $5-20 (varies by usage)
- Depends on: execution frequency, volume count, regions scanned
- Main costs: Lambda executions, Step Functions transitions, DynamoDB requests
- **Lambda**: Pay per execution (free tier: 1M requests/month)
- **Step Functions**: $0.025 per 1,000 state transitions
- **DynamoDB**: Pay per request (free tier: 25 GB storage)
- **S3**: Pay per storage and requests (free tier: 5 GB)
- **CloudWatch**: Pay per log ingestion and retention
- **SNS**: Pay per notification (free tier: 1,000 notifications/month)

**Potential savings**: Up to 20% storage cost reduction
- Base GP3 storage is ~20% cheaper than GP2
- Additional IOPS/throughput charges reduce overall savings
- Larger volumes with high IOPS requirements may see minimal savings
- Use dry-run mode to calculate exact savings for your environment

*Actual costs depend on your usage patterns and AWS region*

## Limitations

- 6-hour cooldown between volume modifications (AWS requirement)
- SCP cannot prevent GP3→GP2 modifications (AWS limitation)  
- Root volumes skipped by default for safety
- GP3 quotas vary by region and account (check Service Quotas console)

## Troubleshooting

**Migration shows "skipped" volumes:**
- Check 6-hour cooldown period
- Verify volume state (available/in-use only)
- Check for MigrationExempt=true tags

**No cost savings shown:**
- Check regional pricing differences
- Verify pricing API access

**SCP not blocking GP2:**
- Verify SCP is attached to OUs (not root)
- Test in member account, not management account

## Cleanup

```bash
# Delete stack
aws cloudformation delete-stack --stack-name ebs-migration-complete-solution --region us-east-2

# Clean up S3 buckets (if needed)
aws s3 rm s3://ebs-logs-111122223333-us-east-2 --recursive --region us-east-2
aws s3 rb s3://ebs-logs-111122223333-us-east-2 --region us-east-2
aws s3 rm s3://ebs-config-111122223333-us-east-2 --recursive --region us-east-2
aws s3 rb s3://ebs-config-111122223333-us-east-2 --region us-east-2
```

## Support

- **CloudWatch Logs**: `/aws/lambda/ebs-*`
- **S3 Reports**: Detailed CSV files with volume-level results
- **Email Notifications**: Real-time status updates
- **DynamoDB**: Job tracking and progress monitoring

---

