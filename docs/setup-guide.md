# Setup Guide - CloudWatch Logs to Athena Pipeline

## Step 1: Create S3 Buckets

### Using AWS Console:
1. Go to S3 Console
2. Create two buckets:
   - `your-project-glue-scripts` - for Glue job scripts
   - `your-project-processed-logs` - for processed data
   - `your-project-athena-results` - for Athena query results

### Using AWS CLI:
```bash
# Replace with your unique bucket names
export AWS_REGION=us-east-1
export GLUE_SCRIPTS_BUCKET=your-project-glue-scripts-$(date +%s)
export PROCESSED_DATA_BUCKET=your-project-processed-logs-$(date +%s)
export ATHENA_RESULTS_BUCKET=your-project-athena-results-$(date +%s)

# Create buckets
aws s3 mb s3://${GLUE_SCRIPTS_BUCKET} --region ${AWS_REGION}
aws s3 mb s3://${PROCESSED_DATA_BUCKET} --region ${AWS_REGION}
aws s3 mb s3://${ATHENA_RESULTS_BUCKET} --region ${AWS_REGION}
```

## Step 2: Create IAM Role for Glue

### Using AWS Console:
1. Go to IAM Console → Roles → Create Role
2. Select "Glue" as trusted entity
3. Attach these policies:
   - `AWSGlueServiceRole` (AWS managed)
   - Custom inline policy (see below)

### Custom IAM Policy (Inline):
```json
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
        "s3:DeleteObject"
      ],
      "Resource": [
        "arn:aws:s3:::your-project-glue-scripts/*",
        "arn:aws:s3:::your-project-processed-logs/*"
      ]
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket"
      ],
      "Resource": [
        "arn:aws:s3:::your-project-glue-scripts",
        "arn:aws:s3:::your-project-processed-logs"
      ]
    }
  ]
}
```

### Using AWS CLI:
```bash
# Create trust policy file
cat > glue-trust-policy.json <<EOF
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
  --role-name CloudWatchLogsGlueRole \
  --assume-role-policy-document file://glue-trust-policy.json

# Attach AWS managed policy
aws iam attach-role-policy \
  --role-name CloudWatchLogsGlueRole \
  --policy-arn arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole

# Create and attach custom policy
cat > glue-custom-policy.json <<EOF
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
  --role-name CloudWatchLogsGlueRole \
  --policy-name CloudWatchLogsAccess \
  --policy-document file://glue-custom-policy.json
```

## Step 3: Create Sample CloudWatch Logs

### Using AWS CLI:
```bash
# Create log group
aws logs create-log-group --log-group-name /aws/application/sample-app

# Create log stream
aws logs create-log-stream \
  --log-group-name /aws/application/sample-app \
  --log-stream-name app-instance-1

# Put sample log events
aws logs put-log-events \
  --log-group-name /aws/application/sample-app \
  --log-stream-name app-instance-1 \
  --log-events \
    timestamp=$(date +%s)000,message='{"level":"INFO","name":"user-service","message":"User login successful","timestamp":"2024-01-15T10:30:00Z"}' \
    timestamp=$(date +%s)001,message='{"level":"ERROR","name":"payment-service","message":"Payment processing failed","timestamp":"2024-01-15T10:31:00Z"}' \
    timestamp=$(date +%s)002,message='{"level":"INFO","name":"order-service","message":"Order created","timestamp":"2024-01-15T10:32:00Z"}'
```

### Using Python Script:
```python
import boto3
import json
import time
from datetime import datetime

logs_client = boto3.client('logs', region_name='us-east-1')

log_group_name = '/aws/application/sample-app'
log_stream_name = 'app-instance-1'

# Sample log entries
sample_logs = [
    {"level": "INFO", "name": "user-service", "message": "User login successful"},
    {"level": "ERROR", "name": "payment-service", "message": "Payment processing failed"},
    {"level": "INFO", "name": "order-service", "message": "Order created"},
    {"level": "ERROR", "name": "user-service", "message": "Authentication failed"},
    {"level": "INFO", "name": "notification-service", "message": "Email sent"},
]

# Create log events
log_events = []
current_time = int(time.time() * 1000)

for i, log in enumerate(sample_logs):
    log_events.append({
        'timestamp': current_time + i * 1000,
        'message': json.dumps(log)
    })

# Put log events
logs_client.put_log_events(
    logGroupName=log_group_name,
    logStreamName=log_stream_name,
    logEvents=log_events
)
```

## Step 4: Upload Glue Script to S3

```bash
# Upload the Glue ETL script
aws s3 cp glue-scripts/cloudwatch-logs-etl.py s3://${GLUE_SCRIPTS_BUCKET}/scripts/
```

## Step 5: Create Glue Database

### Using AWS Console:
1. Go to AWS Glue Console → Databases
2. Click "Add database"
3. Name: `cloudwatch_logs_db`

### Using AWS CLI:
```bash
aws glue create-database \
  --database-input '{"Name":"cloudwatch_logs_db","Description":"Database for processed CloudWatch logs"}'
```

## Step 6: Verify Setup

Run these commands to verify:

```bash
# Check S3 buckets
aws s3 ls

# Check IAM role
aws iam get-role --role-name CloudWatchLogsGlueRole

# Check CloudWatch log group
aws logs describe-log-groups --log-group-name-prefix /aws/application/sample-app

# Check Glue database
aws glue get-database --name cloudwatch_logs_db
```

## Next Steps
Proceed to [Deployment Guide](deployment-guide.md) to create and run the Glue job.
