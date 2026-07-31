#!/bin/bash
# Setup script for CloudWatch Logs to Athena Pipeline
# This script automates the infrastructure setup

set -e  # Exit on error

echo "=========================================="
echo "CloudWatch Logs to Athena Pipeline Setup"
echo "=========================================="
echo ""

# Configuration
read -p "Enter AWS Region (default: us-east-1): " AWS_REGION
AWS_REGION=${AWS_REGION:-us-east-1}

read -p "Enter project prefix (default: cwlogs-project): " PROJECT_PREFIX
PROJECT_PREFIX=${PROJECT_PREFIX:-cwlogs-project}

TIMESTAMP=$(date +%s)
GLUE_SCRIPTS_BUCKET="${PROJECT_PREFIX}-glue-scripts-${TIMESTAMP}"
PROCESSED_DATA_BUCKET="${PROJECT_PREFIX}-processed-logs-${TIMESTAMP}"
ATHENA_RESULTS_BUCKET="${PROJECT_PREFIX}-athena-results-${TIMESTAMP}"
ROLE_NAME="${PROJECT_PREFIX}-glue-role"
LOG_GROUP_NAME="/aws/application/sample-app"

echo ""
echo "Configuration:"
echo "  Region: ${AWS_REGION}"
echo "  Glue Scripts Bucket: ${GLUE_SCRIPTS_BUCKET}"
echo "  Processed Data Bucket: ${PROCESSED_DATA_BUCKET}"
echo "  Athena Results Bucket: ${ATHENA_RESULTS_BUCKET}"
echo "  IAM Role: ${ROLE_NAME}"
echo "  Log Group: ${LOG_GROUP_NAME}"
echo ""

read -p "Proceed with setup? (y/n): " CONFIRM
if [ "$CONFIRM" != "y" ]; then
    echo "Setup cancelled."
    exit 0
fi

# Step 1: Create S3 Buckets
echo ""
echo "Step 1: Creating S3 buckets..."
aws s3 mb "s3://${GLUE_SCRIPTS_BUCKET}" --region "${AWS_REGION}"
aws s3 mb "s3://${PROCESSED_DATA_BUCKET}" --region "${AWS_REGION}"
aws s3 mb "s3://${ATHENA_RESULTS_BUCKET}" --region "${AWS_REGION}"
echo "✓ S3 buckets created"

# Step 2: Create IAM Role
echo ""
echo "Step 2: Creating IAM role for Glue..."

# Create trust policy
cat > /tmp/glue-trust-policy.json <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "Service": "glue.amazonaws.com"
      },
      "Action": "sts:AssumeRole"
    }
  ]
}
EOF

# Create role
aws iam create-role \
  --role-name "${ROLE_NAME}" \
  --assume-role-policy-document file:///tmp/glue-trust-policy.json \
  || echo "Role may already exist"

# Attach AWS managed policy
aws iam attach-role-policy \
  --role-name "${ROLE_NAME}" \
  --policy-arn arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole \
  || true

# Create custom policy
cat > /tmp/glue-custom-policy.json <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "logs:DescribeLogGroups",
        "logs:DescribeLogStreams",
        "logs:GetLogEvents",
        "logs:FilterLogEvents"
      ],
      "Resource": "*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:ListBucket"
      ],
      "Resource": [
        "arn:aws:s3:::${GLUE_SCRIPTS_BUCKET}",
        "arn:aws:s3:::${GLUE_SCRIPTS_BUCKET}/*",
        "arn:aws:s3:::${PROCESSED_DATA_BUCKET}",
        "arn:aws:s3:::${PROCESSED_DATA_BUCKET}/*"
      ]
    }
  ]
}
EOF

aws iam put-role-policy \
  --role-name "${ROLE_NAME}" \
  --policy-name CloudWatchLogsAccess \
  --policy-document file:///tmp/glue-custom-policy.json

echo "✓ IAM role created"

# Step 3: Create CloudWatch Log Group
echo ""
echo "Step 3: Creating CloudWatch log group..."
aws logs create-log-group --log-group-name "${LOG_GROUP_NAME}" \
  || echo "Log group may already exist"
echo "✓ Log group created"

# Step 4: Upload Glue script
echo ""
echo "Step 4: Uploading Glue ETL script..."
aws s3 cp glue-scripts/cloudwatch-logs-etl.py "s3://${GLUE_SCRIPTS_BUCKET}/scripts/"
echo "✓ Script uploaded"

# Step 5: Create Glue database
echo ""
echo "Step 5: Creating Glue database..."
aws glue create-database \
  --database-input "{\"Name\":\"cloudwatch_logs_db\",\"Description\":\"Database for processed CloudWatch logs\"}" \
  || echo "Database may already exist"
echo "✓ Database created"

# Step 6: Create Glue job
echo ""
echo "Step 6: Creating Glue ETL job..."
ROLE_ARN=$(aws iam get-role --role-name "${ROLE_NAME}" --query 'Role.Arn' --output text)

aws glue create-job \
  --name cloudwatch-logs-etl-job \
  --role "${ROLE_ARN}" \
  --command "{\"Name\":\"glueetl\",\"ScriptLocation\":\"s3://${GLUE_SCRIPTS_BUCKET}/scripts/cloudwatch-logs-etl.py\",\"PythonVersion\":\"3\"}" \
  --default-arguments "{
    \"--job-language\":\"python\",
    \"--LOG_GROUP_NAME\":\"${LOG_GROUP_NAME}\",
    \"--OUTPUT_BUCKET\":\"${PROCESSED_DATA_BUCKET}\",
    \"--OUTPUT_PREFIX\":\"processed-logs\",
    \"--LOOKBACK_DAYS\":\"7\",
    \"--enable-continuous-cloudwatch-log\":\"true\",
    \"--enable-spark-ui\":\"true\"
  }" \
  --max-retries 0 \
  --timeout 60 \
  --glue-version 4.0 \
  --number-of-workers 2 \
  --worker-type G.1X \
  || echo "Job may already exist"

echo "✓ Glue job created"

# Save configuration
echo ""
echo "Step 7: Saving configuration..."
cat > config/deployment-config.sh <<EOF
# Auto-generated deployment configuration
export AWS_REGION="${AWS_REGION}"
export GLUE_SCRIPTS_BUCKET="${GLUE_SCRIPTS_BUCKET}"
export PROCESSED_DATA_BUCKET="${PROCESSED_DATA_BUCKET}"
export ATHENA_RESULTS_BUCKET="${ATHENA_RESULTS_BUCKET}"
export ROLE_NAME="${ROLE_NAME}"
export LOG_GROUP_NAME="${LOG_GROUP_NAME}"
export ROLE_ARN="${ROLE_ARN}"
EOF

echo "✓ Configuration saved to config/deployment-config.sh"

# Print summary
echo ""
echo "=========================================="
echo "Setup Complete!"
echo "=========================================="
echo ""
echo "Next Steps:"
echo "1. Create sample logs: python scripts/create-sample-logs.py"
echo "2. Run Glue job: aws glue start-job-run --job-name cloudwatch-logs-etl-job"
echo "3. Query with Athena (see athena-queries/ directory)"
echo ""
echo "Configuration saved to: config/deployment-config.sh"
echo "Source it with: source config/deployment-config.sh"
echo ""
