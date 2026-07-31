"""
AWS Glue ETL Job: CloudWatch Logs Processing
This job extracts CloudWatch logs, filters by severity (ERROR, INFO),
organizes by name tags, and stores in S3 with date partitions.
"""

import sys
import boto3
import json
from datetime import datetime, timedelta
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, year, month, dayofmonth, from_json
from pyspark.sql.types import StructType, StructField, StringType, TimestampType

# Get job parameters
args = getResolvedOptions(sys.argv, [
    'JOB_NAME',
    'LOG_GROUP_NAME',
    'OUTPUT_BUCKET',
    'OUTPUT_PREFIX',
    'LOOKBACK_DAYS'
])

# Initialize Glue context
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

print(f"Starting job: {args['JOB_NAME']}")
print(f"Processing log group: {args['LOG_GROUP_NAME']}")

# CloudWatch Logs client
logs_client = boto3.client('logs')

def fetch_cloudwatch_logs(log_group_name, lookback_days=7):
    """
    Fetch logs from CloudWatch Logs
    """
    print(f"Fetching logs from {log_group_name} for last {lookback_days} days")
    
    # Calculate time range
    end_time = int(datetime.now().timestamp() * 1000)
    start_time = int((datetime.now() - timedelta(days=int(lookback_days))).timestamp() * 1000)
    
    all_log_events = []
    
    try:
        # Get all log streams
        log_streams = []
        next_token = None
        
        while True:
            if next_token:
                response = logs_client.describe_log_streams(
                    logGroupName=log_group_name,
                    nextToken=next_token,
                    orderBy='LastEventTime',
                    descending=True
                )
            else:
                response = logs_client.describe_log_streams(
                    logGroupName=log_group_name,
                    orderBy='LastEventTime',
                    descending=True
                )
            
            log_streams.extend(response.get('logStreams', []))
            next_token = response.get('nextToken')
            
            if not next_token:
                break
        
        print(f"Found {len(log_streams)} log streams")
        
        # Fetch events from each stream
        for log_stream in log_streams:
            stream_name = log_stream['logStreamName']
            print(f"Processing stream: {stream_name}")
            
            next_token = None
            while True:
                if next_token:
                    response = logs_client.get_log_events(
                        logGroupName=log_group_name,
                        logStreamName=stream_name,
                        startTime=start_time,
                        endTime=end_time,
                        nextToken=next_token
                    )
                else:
                    response = logs_client.get_log_events(
                        logGroupName=log_group_name,
                        logStreamName=stream_name,
                        startTime=start_time,
                        endTime=end_time
                    )
                
                events = response.get('events', [])
                all_log_events.extend(events)
                
                next_forward_token = response.get('nextForwardToken')
                
                # Break if no more events
                if not events or next_token == next_forward_token:
                    break
                    
                next_token = next_forward_token
        
        print(f"Total log events fetched: {len(all_log_events)}")
        return all_log_events
        
    except Exception as e:
        print(f"Error fetching logs: {str(e)}")
        raise

def parse_log_message(message):
    """
    Parse log message (assumes JSON format)
    Returns dict with level, name, message, timestamp
    """
    try:
        log_data = json.loads(message)
        return log_data
    except json.JSONDecodeError:
        # If not JSON, try to extract basic info
        return {
            'level': 'UNKNOWN',
            'name': 'unknown',
            'message': message,
            'timestamp': None
        }

def process_logs(log_events):
    """
    Process CloudWatch log events using Spark
    """
    print("Processing log events with Spark")
    
    # Prepare data for DataFrame
    processed_records = []
    
    for event in log_events:
        timestamp_ms = event.get('timestamp')
        message = event.get('message', '')
        
        # Parse the message
        parsed = parse_log_message(message)
        
        # Extract fields
        level = parsed.get('level', 'UNKNOWN')
        name = parsed.get('name', 'unknown')
        log_message = parsed.get('message', message)
        
        # Convert timestamp to datetime
        log_timestamp = datetime.fromtimestamp(timestamp_ms / 1000.0)
        
        # Filter for ERROR and INFO only
        if level in ['ERROR', 'INFO']:
            processed_records.append({
                'timestamp': log_timestamp,
                'level': level,
                'name': name,
                'message': log_message,
                'year': log_timestamp.year,
                'month': log_timestamp.month,
                'day': log_timestamp.day,
                'date': log_timestamp.date().isoformat()
            })
    
    print(f"Processed records (ERROR + INFO): {len(processed_records)}")
    
    # Create Spark DataFrame
    if processed_records:
        df = spark.createDataFrame(processed_records)
        return df
    else:
        # Return empty DataFrame with schema
        schema = StructType([
            StructField('timestamp', TimestampType(), True),
            StructField('level', StringType(), True),
            StructField('name', StringType(), True),
            StructField('message', StringType(), True),
            StructField('year', StringType(), True),
            StructField('month', StringType(), True),
            StructField('day', StringType(), True),
            StructField('date', StringType(), True)
        ])
        return spark.createDataFrame([], schema)

# Main ETL Process
print("=" * 80)
print("STEP 1: Fetching CloudWatch Logs")
print("=" * 80)

log_events = fetch_cloudwatch_logs(
    args['LOG_GROUP_NAME'],
    args['LOOKBACK_DAYS']
)

print("\n" + "=" * 80)
print("STEP 2: Processing and Filtering Logs")
print("=" * 80)

df = process_logs(log_events)

# Show sample data
print("\nSample processed data:")
df.show(10, truncate=False)

print("\nData summary by level:")
df.groupBy('level').count().show()

print("\nData summary by name:")
df.groupBy('name').count().show()

print("\n" + "=" * 80)
print("STEP 3: Writing to S3 with Date Partitions")
print("=" * 80)

output_path = f"s3://{args['OUTPUT_BUCKET']}/{args['OUTPUT_PREFIX']}"
print(f"Output path: {output_path}")

# Write to S3 partitioned by year, month, day
df.write \
    .partitionBy('year', 'month', 'day') \
    .mode('overwrite') \
    .format('parquet') \
    .option('compression', 'snappy') \
    .save(output_path)

print(f"Data successfully written to {output_path}")

# Print statistics
total_records = df.count()
error_count = df.filter(col('level') == 'ERROR').count()
info_count = df.filter(col('level') == 'INFO').count()

print("\n" + "=" * 80)
print("JOB STATISTICS")
print("=" * 80)
print(f"Total records processed: {total_records}")
print(f"ERROR records: {error_count}")
print(f"INFO records: {info_count}")
print(f"Unique services: {df.select('name').distinct().count()}")
print(f"Date range: {df.agg({'date': 'min'}).collect()[0][0]} to {df.agg({'date': 'max'}).collect()[0][0]}")

job.commit()
print("\nJob completed successfully!")
