#!/bin/bash

# Complete EBS GP2→GP3 Migration Solution Deployment Script
# Includes all fixes and enhancements for first-time deployment success

set -e

# Ensure temp files from Lambda test invocations are cleaned up on any exit
trap 'rm -f /tmp/discovery-test.json /tmp/cost-test.json /tmp/formatter-test.json /tmp/csv-test.json' EXIT

# Parse deployment mode
MODE=${1:-full}

case $MODE in
    migration)
        ENABLE_MIGRATION=true
        ENABLE_GOVERNANCE=false
        ENABLE_SCP=false
        ;;
    config)
        ENABLE_MIGRATION=false
        ENABLE_GOVERNANCE=true
        ENABLE_SCP=false
        ;;
    scp)
        ENABLE_MIGRATION=false
        ENABLE_GOVERNANCE=false
        ENABLE_SCP=true
        ;;
    full)
        ENABLE_MIGRATION=true
        ENABLE_GOVERNANCE=true
        ENABLE_SCP=true
        ;;
    --dry-run)
        echo "Dry-run mode: Showing deployment configuration"
        echo ""
        MODE=${2:-full}
        case $MODE in
            migration) ENABLE_MIGRATION=true; ENABLE_GOVERNANCE=false; ENABLE_SCP=false ;;
            config) ENABLE_MIGRATION=false; ENABLE_GOVERNANCE=true; ENABLE_SCP=false ;;
            scp) ENABLE_MIGRATION=false; ENABLE_GOVERNANCE=false; ENABLE_SCP=true ;;
            full) ENABLE_MIGRATION=true; ENABLE_GOVERNANCE=true; ENABLE_SCP=true ;;
            *) echo "Invalid mode: $MODE"; exit 1 ;;
        esac
        echo "Mode: $MODE"
        echo "Migration: $ENABLE_MIGRATION"
        echo "Governance: $ENABLE_GOVERNANCE"
        echo "SCP: $ENABLE_SCP"
        echo "Region: ${AWS_DEFAULT_REGION:-us-east-2}"
        echo "Notification Email: ${NOTIFICATION_EMAIL:-admin@example.com}"
        echo "Compliance Email: ${COMPLIANCE_EMAIL:-compliance@example.com}"
        echo ""
        echo "Resources to be deployed:"
        [ "$ENABLE_MIGRATION" = "true" ] && echo "  - 9 Lambda functions (migration workflow)"
        [ "$ENABLE_MIGRATION" = "true" ] && echo "  - Step Functions state machine"
        [ "$ENABLE_MIGRATION" = "true" ] && echo "  - 3 DynamoDB tables"
        [ "$ENABLE_MIGRATION" = "true" ] && echo "  - S3 bucket for logs"
        [ "$ENABLE_GOVERNANCE" = "true" ] && echo "  - AWS Config recorder"
        [ "$ENABLE_GOVERNANCE" = "true" ] && echo "  - Compliance monitoring Lambda"
        [ "$ENABLE_GOVERNANCE" = "true" ] && echo "  - EventBridge rules"
        [ "$ENABLE_SCP" = "true" ] && echo "  - Service Control Policy (requires Organizations admin)"
        exit 0
        ;;
    --help|-h)
        echo "Usage: $0 [MODE]"
        echo ""
        echo "Modes:"
        echo "  migration - Migration workflow only (migrate existing GP2 volumes)"
        echo "  config    - AWS Config monitoring only (detect GP2 in management account)"
        echo "  scp       - SCP only (block GP2 creation org-wide)"
        echo "  full      - Complete solution: migration + config + scp (default)"
        echo ""
        echo "Environment Variables:"
        echo "  NOTIFICATION_EMAIL           - Email for migration notifications (default: admin@example.com)"
        echo "  COMPLIANCE_EMAIL             - Email for compliance notifications (default: compliance@example.com)"
        echo "  AWS_DEFAULT_REGION           - AWS region for deployment (default: us-east-2)"
        echo "  ENABLE_SCHEDULED_DISCOVERY   - Enable weekly discovery (default: false)"
        echo ""
        echo "Examples:"
        echo "  $0 migration                                              # Migrate existing volumes only"
        echo "  $0 scp                                                    # Block future GP2 creation only"
        echo "  $0 --dry-run full                                         # Preview full deployment"
        echo "  NOTIFICATION_EMAIL=user@example.com $0 full               # Full solution with custom email"
        echo "  ENABLE_SCHEDULED_DISCOVERY=true $0 migration              # Enable weekly discovery scans"
        exit 0
        ;;
    *)
        echo "ERROR: Invalid mode '$MODE'"
        echo "Run '$0 --help' for usage information"
        exit 1
        ;;
esac

# Configuration
STACK_NAME="ebs-migration-complete-solution"
REGION=${AWS_DEFAULT_REGION:-us-east-2}
NOTIFICATION_EMAIL=${NOTIFICATION_EMAIL:-"admin@example.com"}
COMPLIANCE_EMAIL=${COMPLIANCE_EMAIL:-"compliance@example.com"}
ENABLE_SCHEDULED_DISCOVERY=${ENABLE_SCHEDULED_DISCOVERY:-false}

echo "========================================"
echo "EBS GP2->GP3 Complete Migration Solution"
echo "========================================"
echo "Deployment Mode: $MODE"
echo "Migration: $ENABLE_MIGRATION"
echo "Governance: $ENABLE_GOVERNANCE"
echo "SCP: $ENABLE_SCP"
echo "Region: $REGION"
echo "======================================="

# Check Organizations permissions for SCP deployment
if [ "$ENABLE_SCP" = "true" ]; then
    echo "Checking AWS Organizations permissions..."
    if ! aws organizations describe-organization &>/dev/null; then
        echo "ERROR: SCP deployment requires AWS Organizations admin permissions."
        echo "Either:"
        echo "  1. Run this script in the management account with Organizations access"
        echo "  2. Deploy without SCP using: $0 ${MODE//-scp/}"
        exit 1
    fi
    echo "SUCCESS: Organizations access confirmed"
fi

# Check prerequisites
echo "Checking prerequisites..."

if ! command -v aws &> /dev/null; then
    echo "ERROR: AWS CLI not found. Please install AWS CLI."
    exit 1
fi

if ! aws sts get-caller-identity &> /dev/null; then
    echo "ERROR: AWS credentials not configured. Please run 'aws configure'."
    exit 1
fi

if ! command -v zip &> /dev/null; then
    echo "ERROR: zip command not found. Please install zip utility."
    exit 1
fi

if ! command -v python3 &> /dev/null; then
    echo "ERROR: python3 not found. Please install Python 3."
    exit 1
fi

# Validate AWS region
if ! aws ec2 describe-regions --region "${REGION}" &>/dev/null; then
    echo "ERROR: Invalid AWS region: ${REGION}"
    exit 1
fi

echo "SUCCESS: Prerequisites check passed"

# Create S3 bucket for deployment artifacts
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
BUCKET_NAME="ebs-migration-deployment-${ACCOUNT_ID}-${REGION}"

echo "Creating S3 bucket for deployment artifacts..."

# Check if bucket exists
if aws s3 ls "s3://${BUCKET_NAME}" 2>&1 | grep -q 'NoSuchBucket'; then
    if aws s3 mb "s3://${BUCKET_NAME}" --region "${REGION}" 2>/dev/null; then
        echo "SUCCESS: Created S3 bucket: ${BUCKET_NAME}"
    else
        echo "ERROR: Failed to create S3 bucket. Check permissions and try again."
        exit 1
    fi
else
    echo "SUCCESS: S3 bucket already exists: ${BUCKET_NAME}"
fi

# Clean up any existing deployment artifacts
echo "Cleaning up existing deployment artifacts..."
aws s3 rm "s3://${BUCKET_NAME}/lambda-functions/" --recursive --quiet || true

# Package Lambda functions based on deployment mode
if [ "$ENABLE_SCP" = "true" ] && [ "$ENABLE_MIGRATION" = "false" ] && [ "$ENABLE_GOVERNANCE" = "false" ]; then
    echo "SCP-only mode: Skipping Lambda packaging"
else
    echo "Packaging Lambda functions..."
    
    cd ../lambda-functions
    
    # Create temporary directory for packaging
    TEMP_DIR=$(mktemp -d)
    echo "Using temporary directory: ${TEMP_DIR}"
    
    # Function to package Lambda with shared library
    package_lambda() {
        local func_name=$1
        local handler_file=$2
        
        echo "Packaging ${func_name}..."
        
        # Create function directory
        func_dir="${TEMP_DIR}/${func_name}"
        mkdir -p "${func_dir}"
        
        # Copy main handler
        cp "${handler_file}" "${func_dir}/"
        
        # Copy shared library
        cp ebs_migration_shared.py "${func_dir}/"
        
        # Copy requirements if exists
        if [ -f requirements.txt ]; then
            cp requirements.txt "${func_dir}/"
            
            # Install dependencies if requirements exist (skip boto3 as it's in Lambda runtime)
            if [ -s requirements.txt ]; then
                if ! grep -q "^boto3" requirements.txt || grep -v "^boto3\|^botocore" requirements.txt | grep -q "."; then
                    pip3 install -r requirements.txt -t "${func_dir}/" --quiet 2>/dev/null || echo "Warning: pip3 install failed, continuing without additional dependencies"
                fi
            fi
        fi
        
        # Create ZIP package
        cd "${func_dir}"
        zip -r "../${func_name}.zip" . --quiet
        cd - > /dev/null
        
        # Upload to S3
        aws s3 cp "${TEMP_DIR}/${func_name}.zip" "s3://${BUCKET_NAME}/lambda-functions/${func_name}.zip"
        
        echo "SUCCESS: Packaged and uploaded ${func_name}"
    }
    
    # Package Lambda functions based on mode
    if [ "$ENABLE_MIGRATION" = "true" ]; then
        package_lambda "region_resolver" "region_resolver.py"
        package_lambda "volume_discoverer" "volume_discoverer.py"
        package_lambda "cost_analyzer" "cost_analyzer.py"
        package_lambda "migration_orchestrator" "migration_orchestrator.py"
        package_lambda "migration_workflow_orchestrator" "migration_workflow_orchestrator.py"
        package_lambda "output_formatter" "output_formatter.py"
        package_lambda "csv_report_generator" "csv_report_generator.py"
        package_lambda "completion_tracker" "completion_tracker.py"
        package_lambda "progress_notifier" "progress_notifier.py"
    fi
    
    if [ "$ENABLE_GOVERNANCE" = "true" ]; then
        # Compliance monitor needs migration_orchestrator as a dependency
        echo "Packaging compliance_monitor with dependencies..."
        func_dir="${TEMP_DIR}/compliance_monitor"
        mkdir -p "${func_dir}"
        cp compliance_monitor.py "${func_dir}/"
        cp migration_orchestrator.py "${func_dir}/"  # Dependency
        cp ebs_migration_shared.py "${func_dir}/"
        cd "${func_dir}"
        zip -r "../compliance_monitor.zip" . --quiet
        cd - > /dev/null
        aws s3 cp "${TEMP_DIR}/compliance_monitor.zip" "s3://${BUCKET_NAME}/lambda-functions/compliance_monitor.zip"
        echo "SUCCESS: Packaged and uploaded compliance_monitor"
    fi
    
    # Clean up temporary directory
    rm -rf "${TEMP_DIR}"
    
    echo "SUCCESS: Lambda functions packaged and uploaded"
fi

# Deploy CloudFormation stack
echo "Deploying CloudFormation stack..."

cd ../cloudformation

# Upload template to S3 (template is too large for direct upload)
echo "Uploading CloudFormation template to S3..."
aws s3 cp ebs-migration-solution-integrated.yaml "s3://${BUCKET_NAME}/cloudformation/ebs-migration-solution-integrated.yaml"
TEMPLATE_URL="https://${BUCKET_NAME}.s3.${REGION}.amazonaws.com/cloudformation/ebs-migration-solution-integrated.yaml"
echo "Template URL: ${TEMPLATE_URL}"

# Check if stack exists
if aws cloudformation describe-stacks --stack-name "${STACK_NAME}" --region "${REGION}" &> /dev/null; then
    echo "Stack exists. Updating..."
    OPERATION="update-stack"
else
    echo "Creating new stack..."
    OPERATION="create-stack"
fi

# Deploy stack
aws cloudformation ${OPERATION} \
    --stack-name "${STACK_NAME}" \
    --template-url "${TEMPLATE_URL}" \
    --parameters \
        ParameterKey=NotificationEmail,ParameterValue="${NOTIFICATION_EMAIL}" \
        ParameterKey=ComplianceNotificationEmail,ParameterValue="${COMPLIANCE_EMAIL}" \
        ParameterKey=EnableSafeMode,ParameterValue=true \
        ParameterKey=DefaultBatchSize,ParameterValue=40 \
        ParameterKey=LogRetentionDays,ParameterValue=30 \
        ParameterKey=EnableMigration,ParameterValue=$ENABLE_MIGRATION \
        ParameterKey=EnableGovernance,ParameterValue=$ENABLE_GOVERNANCE \
        ParameterKey=NotificationBatchInterval,ParameterValue=1h \
        ParameterKey=EnableSCPDeployment,ParameterValue=$ENABLE_SCP \
        ParameterKey=AutoApprovalThreshold,ParameterValue=5.0 \
        ParameterKey=EnableScheduledDiscovery,ParameterValue=$ENABLE_SCHEDULED_DISCOVERY \
        ParameterKey=S3Bucket,ParameterValue="${BUCKET_NAME}" \
        ParameterKey=S3KeyPrefix,ParameterValue="lambda-functions" \
        ParameterKey=ProjectName,ParameterValue="EBS-GP2-GP3-Migration" \
        ParameterKey=CostCenter,ParameterValue="Infrastructure" \
        ParameterKey=Owner,ParameterValue="${USER:-CloudOps}" \
    --capabilities CAPABILITY_NAMED_IAM \
    --region "${REGION}"

echo "Waiting for stack deployment to complete..."

# Wait for stack operation to complete
if [ "${OPERATION}" = "create-stack" ]; then
    aws cloudformation wait stack-create-complete --stack-name "${STACK_NAME}" --region "${REGION}"
else
    aws cloudformation wait stack-update-complete --stack-name "${STACK_NAME}" --region "${REGION}"
fi

# Check deployment status
STACK_STATUS=$(aws cloudformation describe-stacks --stack-name "${STACK_NAME}" --region "${REGION}" --query 'Stacks[0].StackStatus' --output text)

if [[ "${STACK_STATUS}" == *"COMPLETE"* ]]; then
    echo "SUCCESS: Stack deployment completed successfully"
else
    echo "ERROR: Stack deployment failed with status: ${STACK_STATUS}"
    exit 1
fi

# Get stack outputs
echo "Retrieving stack outputs..."

if [ "$ENABLE_MIGRATION" = "true" ]; then
    STATE_MACHINE_ARN=$(aws cloudformation describe-stacks --stack-name "${STACK_NAME}" --region "${REGION}" --query 'Stacks[0].Outputs[?OutputKey==`MigrationStateMachineArn`].OutputValue' --output text)
    S3_BUCKET=$(aws cloudformation describe-stacks --stack-name "${STACK_NAME}" --region "${REGION}" --query 'Stacks[0].Outputs[?OutputKey==`S3BucketName`].OutputValue' --output text)
fi

# Test deployment
echo "Testing deployment..."

# Skip tests if migration not deployed
if [ "$ENABLE_MIGRATION" = "false" ]; then
    echo "Skipping migration tests (migration workflow not deployed)"
    echo "========================================"
    echo "DEPLOYMENT COMPLETED SUCCESSFULLY!"
    echo "========================================"
    
    if [ "$ENABLE_GOVERNANCE" = "true" ]; then
        echo "AWS Config deployed. To verify:"
        echo "aws configservice describe-configuration-recorder-status --region $REGION"
        echo ""
        echo "IMPORTANT: Confirm SNS subscription in your email: $COMPLIANCE_EMAIL"
    fi
    
    if [ "$ENABLE_SCP" = "true" ]; then
        echo "========================================"
        echo "WARNING: SCP Policy Not Attached"
        echo "========================================"
        echo "The SCP policy has been created but is NOT attached to any OUs."
        echo "This is intentional for safety - you must manually attach it."
        echo ""
        echo "To attach the SCP:"
        echo "1. Go to AWS Organizations console"
        echo "2. Navigate to Policies > Service control policies"
        echo "3. Find policy: PreventGP2VolumeCreation"
        echo "4. Attach to desired OUs (NOT the root)"
        echo ""
        echo "To test after attaching:"
        echo "aws ec2 create-volume --size 1 --volume-type gp2 --availability-zone ${REGION}a --region $REGION"
    fi
    
    exit 0
fi

# Test 1: Volume Discovery (Hybrid format)
echo "Testing volume discovery..."
DISCOVERY_RESULT=$(aws lambda invoke \
    --function-name ebs-volume-discoverer \
    --payload '{"regions":["'${REGION}'"],"skip_root":true}' \
    --cli-binary-format raw-in-base64-out \
    --region "${REGION}" \
    /tmp/discovery-test.json 2>&1)

if echo "${DISCOVERY_RESULT}" | grep -q "StatusCode.*200"; then
    echo "SUCCESS: Volume discovery test passed"
else
    echo "ERROR: Volume discovery test failed"
    cat /tmp/discovery-test.json
fi

# Test 2: Cost Analysis (Hybrid format - needs job_id and s3_key)
echo "Testing cost analysis..."
# Get job details from discovery test
if [ -f /tmp/discovery-test.json ]; then
    JOB_ID=$(cat /tmp/discovery-test.json | python3 -c "import sys, json; data=json.load(sys.stdin); print(data.get('job_id', ''))" 2>/dev/null || echo "")
    S3_KEY=$(cat /tmp/discovery-test.json | python3 -c "import sys, json; data=json.load(sys.stdin); print(data.get('s3_key', ''))" 2>/dev/null || echo "")
    
    if [ -n "$JOB_ID" ] && [ -n "$S3_KEY" ]; then
        COST_RESULT=$(aws lambda invoke \
            --function-name ebs-cost-analyzer \
            --payload '{"job_id":"'${JOB_ID}'","s3_key":"'${S3_KEY}'"}' \
            --cli-binary-format raw-in-base64-out \
            --region "${REGION}" \
            /tmp/cost-test.json 2>&1)
        
        if echo "${COST_RESULT}" | grep -q "StatusCode.*200"; then
            echo "SUCCESS: Cost analysis test passed"
        else
            echo "ERROR: Cost analysis test failed"
            cat /tmp/cost-test.json
        fi
    else
        echo "WARNING: Skipping cost analysis test - no job data from discovery"
    fi
else
    echo "WARNING: Skipping cost analysis test - discovery test failed"
fi

# Test 3: Output Formatter (Hybrid format)
echo "Testing output formatter..."
FORMATTER_RESULT=$(aws lambda invoke \
    --function-name ebs-output-formatter \
    --payload '{"discovery_job":{"summary":{"total_gp2_volumes":0}},"cost_analysis":{"summary":{"total_savings_monthly":0}}}' \
    --cli-binary-format raw-in-base64-out \
    --region "${REGION}" \
    /tmp/formatter-test.json 2>&1)

if echo "${FORMATTER_RESULT}" | grep -q "StatusCode.*200"; then
    echo "SUCCESS: Output formatter test passed"
else
    echo "ERROR: Output formatter test failed"
    cat /tmp/formatter-test.json
fi

# Test 4: CSV Report Generator (Hybrid format)
echo "Testing CSV report generator..."
CSV_RESULT=$(aws lambda invoke \
    --function-name ebs-csv-report-generator \
    --payload '{"discovery_job":{"summary":{"total_gp2_volumes":0}},"cost_analysis":{"summary":{"total_savings_monthly":0}}}' \
    --cli-binary-format raw-in-base64-out \
    --region "${REGION}" \
    /tmp/csv-test.json 2>&1)

if echo "${CSV_RESULT}" | grep -q "StatusCode.*200"; then
    echo "SUCCESS: CSV report generator test passed"
else
    echo "ERROR: CSV report generator test failed"
    cat /tmp/csv-test.json
fi

# Test 5: Step Functions Workflow (Dry Run)
echo "Testing Step Functions workflow (dry run)..."
EXECUTION_ARN=$(aws stepfunctions start-execution \
    --state-machine-arn "${STATE_MACHINE_ARN}" \
    --input '{"regions":["'${REGION}'"],"skip_root":true,"dry_run":true}' \
    --region "${REGION}" \
    --query 'executionArn' --output text)

echo "Execution ARN: ${EXECUTION_ARN}"

# Wait for execution to complete (max 5 minutes)
echo "Waiting for workflow execution to complete..."
for i in {1..30}; do
    STATUS=$(aws stepfunctions describe-execution --execution-arn "${EXECUTION_ARN}" --region "${REGION}" --query 'status' --output text)
    
    if [ "${STATUS}" = "SUCCEEDED" ]; then
        echo "SUCCESS: Step Functions workflow test passed"
        break
    elif [ "${STATUS}" = "FAILED" ]; then
        echo "ERROR: Step Functions workflow test failed"
        aws stepfunctions describe-execution --execution-arn "${EXECUTION_ARN}" --region "${REGION}"
        break
    else
        echo -n "."
        sleep 10
    fi
done

# Temp file cleanup handled by EXIT trap at top of script

echo "========================================"
echo "DEPLOYMENT COMPLETED SUCCESSFULLY!"
echo "======================================="

echo "Deployment Summary:"
echo -e "Stack Name: ${STACK_NAME}"
echo -e "Region: ${REGION}"
echo -e "Mode: ${MODE}"

if [ "$ENABLE_MIGRATION" = "true" ]; then
    echo -e "State Machine ARN: ${STATE_MACHINE_ARN}"
    echo -e "S3 Logs Bucket: ${S3_BUCKET}"
fi

echo ""
echo "========================================"
echo "IMPORTANT: Confirm SNS Subscriptions"
echo "========================================"
if [ "$ENABLE_MIGRATION" = "true" ]; then
    echo "Check email: ${NOTIFICATION_EMAIL}"
    echo "Confirm the SNS subscription to receive migration notifications."
fi
if [ "$ENABLE_GOVERNANCE" = "true" ]; then
    echo "Check email: ${COMPLIANCE_EMAIL}"
    echo "Confirm the SNS subscription to receive compliance notifications."
fi
echo ""

if [ "$ENABLE_MIGRATION" = "true" ]; then
    echo "Quick Start Commands:"
    echo ""
    echo "# Multi-region discovery and cost analysis (dry run)"
    echo "aws stepfunctions start-execution \\"
    echo "  --state-machine-arn ${STATE_MACHINE_ARN} \\"
    echo "  --input '{\"regions\":[\"us-east-1\",\"us-east-2\",\"us-west-2\"],\"skip_root\":true,\"dry_run\":true}' \\"
    echo "  --region ${REGION}"
    echo ""
    echo "# Production migration"
    echo "aws stepfunctions start-execution \\"
    echo "  --state-machine-arn ${STATE_MACHINE_ARN} \\"
    echo "  --input '{\"regions\":[\"us-east-1\"],\"dry_run\":false}' \\"
    echo "  --region ${REGION}"
    echo ""
    echo "Monitoring:"
    echo -e "S3 Logs: s3://${S3_BUCKET}/ebs-migrations/"
    echo -e "CloudWatch Logs: /aws/lambda/ebs-*"
fi

if [ "$ENABLE_GOVERNANCE" = "true" ]; then
    echo "Verify Config:"
    echo "aws configservice describe-configuration-recorder-status --region ${REGION}"
    echo ""
fi

if [ "$ENABLE_SCP" = "true" ]; then
    echo "Test SCP (in member account - should fail):"
    echo "aws ec2 create-volume --size 1 --volume-type gp2 --availability-zone ${REGION}a --region ${REGION}"
    echo ""
fi

echo "SUCCESS: Ready for EBS GP2->GP3 ${MODE} deployment!"