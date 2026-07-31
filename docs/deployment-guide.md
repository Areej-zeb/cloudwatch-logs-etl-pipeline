# Deployment Guide - Running the Glue Job and Querying with Athena

## Overview
This guide covers creating and running the Glue ETL job, then querying the processed data with Athena.

## Step 1: Upload Glue Script to S3

```bash
# Set your bucket name
export GLUE_SCRIPTS_BUCKET=your-project-glue-scripts

# Upload the main ETL script
aws s3 cp glue-scripts/cloudwatch-logs-etl.py s3://${GLUE_SCRIPTS_BUCKET}/scripts/

# Verify upload
aws s3 ls s3://${GLUE_SCRIPTS_BUCKET}/scripts/
```

## Step 2: Create Glue Job

### Option A: Using AWS Console

1. **Navigate to AWS Glue Console**
   - Go to AWS Glue → ETL jobs → Visual ETL

2. **Create Job**
   - Click "Script editor"
   - Choose "Spark" as engine
   - Click "Create"

3. **Configure Job Settings**
   - **Name**: `cloudwatch-logs-etl-job`
   - **IAM Role**: Select the role created earlier (CloudWatchLogsGlueRole)
   - **Type**: Spark
   - **Glue version**: 4.0 (latest)
   - **Language**: Python 3
   - **Worker type**: G.1X (for testing) or G.2X (for production)
   - **Number of workers**: 2 (minimum) to 10 (for larger datasets)
   - **Script path**: `s3://your-project-glue-scripts/scripts/cloudwatch-logs-etl.py`

4. **Job Parameters** (Add these key-value pairs):
   - `--LOG_GROUP_NAME`: `/aws/application/sample-app`
   - `--OUTPUT_BUCKET`: `your-project-processed-logs`
   - `--OUTPUT_PREFIX`: `processed-logs`
   - `--LOOKBACK_DAYS`: `7`
   - `--enable-continuous-cloudwatch-log`: `true`
   - `--enable-spark-ui`: `true`

5. **Save the Job**

### Option B: Using AWS CLI

```bash
# Set variables
export GLUE_ROLE_ARN=$(aws iam get-role --role-name CloudWatchLogsGlueRole --query 'Role.Arn' --output text)
export GLUE_SCRIPTS_BUCKET=your-project-glue-scripts
export OUTPUT_BUCKET=your-project-processed-logs
export LOG_GROUP_NAME=/aws/application/sample-app

# Create Glue job
aws glue create-job \
  --name cloudwatch-logs-etl-job \
  --role ${GLUE_ROLE_ARN} \
  --command '{"Name":"glueetl","ScriptLocation":"s3://'${GLUE_SCRIPTS_BUCKET}'/scripts/cloudwatch-logs-etl.py","PythonVersion":"3"}' \
  --default-arguments '{
    "--job-language":"python",
    "--LOG_GROUP_NAME":"'${LOG_GROUP_NAME}'",
    "--OUTPUT_BUCKET":"'${OUTPUT_BUCKET}'",
    "--OUTPUT_PREFIX":"processed-logs",
    "--LOOKBACK_DAYS":"7",
    "--enable-continuous-cloudwatch-log":"true",
    "--enable-spark-ui":"true",
    "--enable-metrics":"true"
  }' \
  --max-retries 0 \
  --timeout 60 \
  --glue-version 4.0 \
  --number-of-workers 2 \
  --worker-type G.1X
```

### Option C: Using Python Boto3

Create a file `create-glue-job.py`:

```python
import boto3

glue_client = boto3.client('glue')

response = glue_client.create_job(
    Name='cloudwatch-logs-etl-job',
    Role='arn:aws:iam::YOUR-ACCOUNT-ID:role/CloudWatchLogsGlueRole',
    Command={
        'Name': 'glueetl',
        'ScriptLocation': 's3://your-project-glue-scripts/scripts/cloudwatch-logs-etl.py',
        'PythonVersion': '3'
    },
    DefaultArguments={
        '--job-language': 'python',
        '--LOG_GROUP_NAME': '/aws/application/sample-app',
        '--OUTPUT_BUCKET': 'your-project-processed-logs',
        '--OUTPUT_PREFIX': 'processed-logs',
        '--LOOKBACK_DAYS': '7',
        '--enable-continuous-cloudwatch-log': 'true',
        '--enable-spark-ui': 'true',
        '--enable-metrics': 'true'
    },
    MaxRetries=0,
    Timeout=60,
    GlueVersion='4.0',
    NumberOfWorkers=2,
    WorkerType='G.1X'
)

print(f"Job created: {response['Name']}")
```

## Step 3: Run the Glue Job

### Using AWS Console:
1. Go to AWS Glue → ETL jobs
2. Select `cloudwatch-logs-etl-job`
3. Click "Run"
4. Monitor progress in the "Runs" tab

### Using AWS CLI:

```bash
# Start job run
JOB_RUN_ID=$(aws glue start-job-run \
  --job-name cloudwatch-logs-etl-job \
  --query 'JobRunId' \
  --output text)

echo "Job run started: ${JOB_RUN_ID}"

# Check job status
aws glue get-job-run \
  --job-name cloudwatch-logs-etl-job \
  --run-id ${JOB_RUN_ID} \
  --query 'JobRun.JobRunState' \
  --output text
```

### Monitor Job Execution:

```bash
# Watch job status (repeat until complete)
watch -n 10 'aws glue get-job-run \
  --job-name cloudwatch-logs-etl-job \
  --run-id '${JOB_RUN_ID}' \
  --query JobRun.{State:JobRunState,Duration:ExecutionTime,Error:ErrorMessage}'

# View CloudWatch logs
aws logs tail /aws-glue/jobs/output --follow
aws logs tail /aws-glue/jobs/error --follow
```

## Step 4: Verify Data in S3

```bash
# List processed data
aws s3 ls s3://${OUTPUT_BUCKET}/processed-logs/ --recursive

# Should see structure like:
# processed-logs/year=2024/month=01/day=15/part-xxxxx.snappy.parquet
```

## Step 5: Create Athena Database and Table

### Set up Athena:

```bash
# Create S3 bucket for Athena results if not exists
export ATHENA_RESULTS_BUCKET=your-project-athena-results
aws s3 mb s3://${ATHENA_RESULTS_BUCKET}

# Set Athena workgroup output location (one-time setup)
aws athena create-work-group \
  --name cloudwatch-logs-workgroup \
  --configuration "ResultConfigurationUpdates={OutputLocation=s3://${ATHENA_RESULTS_BUCKET}/}" \
  --description "Workgroup for CloudWatch logs analysis"
```

### Create Database:

```bash
# Using AWS CLI
aws athena start-query-execution \
  --query-string "CREATE DATABASE IF NOT EXISTS cloudwatch_logs_db" \
  --work-group cloudwatch-logs-workgroup \
  --result-configuration "OutputLocation=s3://${ATHENA_RESULTS_BUCKET}/"
```

### Create Table:

First, update the S3 location in `athena-queries/create-table.sql` with your bucket name, then:

```bash
# Read the SQL file and execute
aws athena start-query-execution \
  --query-string file://athena-queries/create-table.sql \
  --query-execution-context Database=cloudwatch_logs_db \
  --work-group cloudwatch-logs-workgroup
```

### Or use Athena Console:
1. Go to Athena Console
2. Select query editor
3. Set query result location: `s3://your-project-athena-results/`
4. Copy and paste SQL from `athena-queries/create-database.sql`
5. Run the query
6. Copy and paste SQL from `athena-queries/create-table.sql`
7. Update the S3 location to match your bucket
8. Run the query

## Step 6: Query Data with Athena

### Test Queries:

```sql
-- 1. Check if data is accessible
SELECT COUNT(*) as total_records
FROM cloudwatch_logs_db.processed_logs;

-- 2. View sample data
SELECT *
FROM cloudwatch_logs_db.processed_logs
LIMIT 10;

-- 3. Query ERROR logs for today
SELECT *
FROM cloudwatch_logs_db.processed_logs
WHERE level = 'ERROR'
  AND date = DATE_FORMAT(CURRENT_DATE, '%Y-%m-%d')
ORDER BY timestamp DESC;

-- 4. Count logs by service name
SELECT name, level, COUNT(*) as count
FROM cloudwatch_logs_db.processed_logs
GROUP BY name, level
ORDER BY count DESC;
```

### Using AWS CLI:

```bash
# Run a query
QUERY_ID=$(aws athena start-query-execution \
  --query-string "SELECT * FROM cloudwatch_logs_db.processed_logs LIMIT 10" \
  --query-execution-context Database=cloudwatch_logs_db \
  --work-group cloudwatch-logs-workgroup \
  --query 'QueryExecutionId' \
  --output text)

# Check query status
aws athena get-query-execution \
  --query-execution-id ${QUERY_ID} \
  --query 'QueryExecution.Status.State'

# Get results
aws athena get-query-results \
  --query-execution-id ${QUERY_ID} \
  --output table
```

## Step 7: Schedule Glue Job (Optional)

To run the job daily:

### Using AWS Console:
1. Go to Glue job details
2. Click "Schedules" tab
3. Add schedule with cron expression: `cron(0 2 * * ? *)` (runs at 2 AM daily)

### Using AWS CLI:

```bash
aws glue create-trigger \
  --name cloudwatch-logs-daily-trigger \
  --type SCHEDULED \
  --schedule "cron(0 2 * * ? *)" \
  --actions JobName=cloudwatch-logs-etl-job \
  --start-on-creation
```

## Troubleshooting

### Job Fails:
- Check CloudWatch Logs: `/aws-glue/jobs/error`
- Verify IAM role permissions
- Ensure log group exists and has data
- Check S3 bucket permissions

### No Data in Athena:
- Verify S3 path in table definition
- Run `MSCK REPAIR TABLE cloudwatch_logs_db.processed_logs`
- Check if partitions exist: `SHOW PARTITIONS cloudwatch_logs_db.processed_logs`

### Query Performance:
- Always filter by date partitions
- Use date column in WHERE clause
- Limit SELECT * queries
- Consider creating views for common queries

## Cost Optimization

1. **Glue Job:**
   - Use smaller worker types for testing (G.1X)
   - Reduce number of workers if dataset is small
   - Schedule jobs during off-peak hours

2. **S3 Storage:**
   - Enable S3 lifecycle policies to archive old data
   - Use Parquet with Snappy compression (already configured)

3. **Athena:**
   - Use partitions (already configured)
   - Select only required columns
   - Use CTAS (Create Table As Select) for frequently accessed data

## Next Steps

- Add more sophisticated log parsing
- Implement data quality checks
- Create Athena views for common queries
- Set up QuickSight dashboards
- Add SNS notifications for job failures
- Implement incremental processing
