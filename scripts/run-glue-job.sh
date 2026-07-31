#!/bin/bash
# Script to run the Glue job and monitor its progress

set -e

# Load configuration if exists
if [ -f config/deployment-config.sh ]; then
    source config/deployment-config.sh
    echo "Loaded configuration from config/deployment-config.sh"
else
    echo "Configuration file not found. Please run setup-infrastructure.sh first."
    exit 1
fi

JOB_NAME="cloudwatch-logs-etl-job"

echo "=========================================="
echo "Running Glue Job: ${JOB_NAME}"
echo "=========================================="
echo ""

# Start job run
echo "Starting job run..."
JOB_RUN_ID=$(aws glue start-job-run \
  --job-name "${JOB_NAME}" \
  --region "${AWS_REGION}" \
  --query 'JobRunId' \
  --output text)

echo "Job run started with ID: ${JOB_RUN_ID}"
echo ""

# Monitor job status
echo "Monitoring job execution..."
echo "(Press Ctrl+C to stop monitoring, job will continue running)"
echo ""

while true; do
    # Get job status
    JOB_STATUS=$(aws glue get-job-run \
      --job-name "${JOB_NAME}" \
      --run-id "${JOB_RUN_ID}" \
      --region "${AWS_REGION}" \
      --query 'JobRun.JobRunState' \
      --output text)
    
    EXECUTION_TIME=$(aws glue get-job-run \
      --job-name "${JOB_NAME}" \
      --run-id "${JOB_RUN_ID}" \
      --region "${AWS_REGION}" \
      --query 'JobRun.ExecutionTime' \
      --output text)
    
    # Print status
    echo "[$(date '+%H:%M:%S')] Status: ${JOB_STATUS} | Execution Time: ${EXECUTION_TIME}s"
    
    # Check if job completed
    if [ "${JOB_STATUS}" = "SUCCEEDED" ]; then
        echo ""
        echo "=========================================="
        echo "Job completed successfully!"
        echo "=========================================="
        echo ""
        
        # Show output location
        echo "Processed data location:"
        echo "s3://${PROCESSED_DATA_BUCKET}/processed-logs/"
        echo ""
        
        # List output files
        echo "Output files:"
        aws s3 ls "s3://${PROCESSED_DATA_BUCKET}/processed-logs/" --recursive --human-readable
        
        break
    elif [ "${JOB_STATUS}" = "FAILED" ] || [ "${JOB_STATUS}" = "STOPPED" ]; then
        echo ""
        echo "=========================================="
        echo "Job ${JOB_STATUS}"
        echo "=========================================="
        echo ""
        
        # Get error message
        ERROR_MSG=$(aws glue get-job-run \
          --job-name "${JOB_NAME}" \
          --run-id "${JOB_RUN_ID}" \
          --region "${AWS_REGION}" \
          --query 'JobRun.ErrorMessage' \
          --output text)
        
        if [ "${ERROR_MSG}" != "None" ]; then
            echo "Error: ${ERROR_MSG}"
        fi
        
        echo ""
        echo "Check CloudWatch Logs for details:"
        echo "Log Group: /aws-glue/jobs/error"
        echo "Log Group: /aws-glue/jobs/output"
        
        exit 1
    fi
    
    # Wait before next check
    sleep 10
done

echo ""
echo "Next steps:"
echo "1. Verify data in S3: aws s3 ls s3://${PROCESSED_DATA_BUCKET}/processed-logs/ --recursive"
echo "2. Create Athena table (see athena-queries/create-table.sql)"
echo "3. Query data with Athena (see athena-queries/sample-queries.sql)"
echo ""
