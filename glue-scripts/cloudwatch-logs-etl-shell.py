"""
AWS Glue Python Shell Job: CloudWatch Logs Processing
Alternative implementation using Python Shell (lighter weight)
Suitable for smaller datasets without Spark
"""

import boto3
import json
import sys
from datetime import datetime, timedelta
import pandas as pd
from io import BytesIO

# Get parameters
LOG_GROUP_NAME = sys.argv[1] if len(sys.argv) > 1 else '/aws/application/sample-app'
OUTPUT_BUCKET = sys.argv[2] if len(sys.argv) > 2 else 'your-project-processed-logs'
OUTPUT_PREFIX = sys.argv[3] if len(sys.argv) > 3 else 'processed-logs'
LOOKBACK_DAYS = int(sys.argv[4]) if len(sys.argv) > 4 else 7

print(f"Processing CloudWatch Logs")
print(f"Log Group: {LOG_GROUP_NAME}")
print(f"Output: s3://{OUTPUT_BUCKET}/{OUTPUT_PREFIX}")
print(f"Lookback Days: {LOOKBACK_DAYS}")

# Initialize AWS clients
logs_client = boto3.client('logs')
s3_client = boto3.client('s3')

def fetch_cloudwatch_logs(log_group_name, lookback_days=7):
    """Fetch logs from CloudWatch"""
    print(f"\nFetching logs from {log_group_name}")
    
    end_time = int(datetime.now().timestamp() * 1000)
    start_time = int((datetime.now() - timedelta(days=lookback_days)).timestamp() * 1000)
    
    all_events = []
    
    # Get log streams
    log_streams = []
    next_token = None
    
    while True:
        kwargs = {
            'logGroupName': log_group_name,
            'orderBy': 'LastEventTime',
            'descending': True
        }
        if next_token:
            kwargs['nextToken'] = next_token
            
        response = logs_client.describe_log_streams(**kwargs)
        log_streams.extend(response.get('logStreams', []))
        next_token = response.get('nextToken')
        
        if not next_token:
            break
    
    print(f"Found {len(log_streams)} log streams")
    
    # Fetch events
    for stream in log_streams:
        stream_name = stream['logStreamName']
        print(f"Processing stream: {stream_name}")
        
        next_token = None
        while True:
            kwargs = {
                'logGroupName': log_group_name,
                'logStreamName': stream_name,
                'startTime': start_time,
                'endTime': end_time
            }
            if next_token:
                kwargs['nextToken'] = next_token
                
            response = logs_client.get_log_events(**kwargs)
            events = response.get('events', [])
            all_events.extend(events)
            
            next_forward_token = response.get('nextForwardToken')
            if not events or next_token == next_forward_token:
                break
            next_token = next_forward_token
    
    print(f"Total events fetched: {len(all_events)}")
    return all_events

def parse_log_message(message):
    """Parse JSON log message"""
    try:
        return json.loads(message)
    except:
        return {
            'level': 'UNKNOWN',
            'name': 'unknown',
            'message': message,
            'timestamp': None
        }

def process_logs(log_events):
    """Process and filter logs"""
    print("\nProcessing logs...")
    
    records = []
    for event in log_events:
        timestamp_ms = event.get('timestamp')
        message = event.get('message', '')
        
        parsed = parse_log_message(message)
        level = parsed.get('level', 'UNKNOWN')
        
        # Filter for ERROR and INFO only
        if level in ['ERROR', 'INFO']:
            log_timestamp = datetime.fromtimestamp(timestamp_ms / 1000.0)
            
            records.append({
                'timestamp': log_timestamp,
                'level': level,
                'name': parsed.get('name', 'unknown'),
                'message': parsed.get('message', message),
                'year': str(log_timestamp.year),
                'month': f"{log_timestamp.month:02d}",
                'day': f"{log_timestamp.day:02d}",
                'date': log_timestamp.date().isoformat()
            })
    
    print(f"Filtered records (ERROR + INFO): {len(records)}")
    return records

def write_to_s3(records, bucket, prefix):
    """Write records to S3 partitioned by date"""
    print("\nWriting to S3...")
    
    if not records:
        print("No records to write")
        return
    
    # Create DataFrame
    df = pd.DataFrame(records)
    
    # Show summary
    print("\nData Summary:")
    print(f"Total records: {len(df)}")
    print(f"\nBy Level:")
    print(df['level'].value_counts())
    print(f"\nBy Name:")
    print(df['name'].value_counts())
    
    # Group by date partitions
    partitions = df.groupby(['year', 'month', 'day'])
    
    for (year, month, day), group in partitions:
        partition_path = f"{prefix}/year={year}/month={month}/day={day}"
        file_key = f"{partition_path}/data.parquet"
        
        print(f"Writing partition: {partition_path} ({len(group)} records)")
        
        # Convert to Parquet
        buffer = BytesIO()
        group.to_parquet(buffer, engine='pyarrow', compression='snappy', index=False)
        buffer.seek(0)
        
        # Upload to S3
        s3_client.put_object(
            Bucket=bucket,
            Key=file_key,
            Body=buffer.getvalue()
        )
    
    print(f"\nSuccessfully written to s3://{bucket}/{prefix}")
    return df

# Main execution
print("\n" + "=" * 80)
print("CloudWatch Logs ETL Job (Python Shell)")
print("=" * 80)

try:
    # Step 1: Fetch logs
    log_events = fetch_cloudwatch_logs(LOG_GROUP_NAME, LOOKBACK_DAYS)
    
    # Step 2: Process logs
    records = process_logs(log_events)
    
    # Step 3: Write to S3
    df = write_to_s3(records, OUTPUT_BUCKET, OUTPUT_PREFIX)
    
    print("\n" + "=" * 80)
    print("JOB COMPLETED SUCCESSFULLY")
    print("=" * 80)
    
    if df is not None and not df.empty:
        print(f"\nDate range: {df['date'].min()} to {df['date'].max()}")
        print(f"Unique services: {df['name'].nunique()}")
    
except Exception as e:
    print(f"\nERROR: {str(e)}")
    import traceback
    traceback.print_exc()
    sys.exit(1)
