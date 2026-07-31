"""
Script to create sample CloudWatch logs for testing
Run this to populate your log group with test data
"""

import boto3
import json
import time
from datetime import datetime, timedelta
import random

# Configuration
LOG_GROUP_NAME = '/aws/application/logs-week4-task4-areej'
LOG_STREAM_NAME = 'app-instance-1'
REGION = 'us-east-1'

# Initialize client
logs_client = boto3.client('logs', region_name=REGION)

# Sample services
SERVICES = [
    'user-service',
    'payment-service',
    'order-service',
    'notification-service',
    'inventory-service',
    'auth-service',
    'api-gateway'
]

# Sample log messages
INFO_MESSAGES = [
    'Request processed successfully',
    'User login successful',
    'Order created',
    'Payment processed',
    'Email sent',
    'Data synchronized',
    'Cache updated',
    'Connection established',
    'Health check passed'
]

ERROR_MESSAGES = [
    'Payment processing failed',
    'Authentication failed',
    'Database connection timeout',
    'Invalid request parameters',
    'Service unavailable',
    'Rate limit exceeded',
    'Connection refused',
    'Timeout error',
    'Null pointer exception'
]

def create_log_group_and_stream():
    """Create log group and stream if they don't exist"""
    try:
        logs_client.create_log_group(logGroupName=LOG_GROUP_NAME)
        print(f"Created log group: {LOG_GROUP_NAME}")
    except logs_client.exceptions.ResourceAlreadyExistsException:
        print(f"Log group already exists: {LOG_GROUP_NAME}")
    
    try:
        logs_client.create_log_stream(
            logGroupName=LOG_GROUP_NAME,
            logStreamName=LOG_STREAM_NAME
        )
        print(f"Created log stream: {LOG_STREAM_NAME}")
    except logs_client.exceptions.ResourceAlreadyExistsException:
        print(f"Log stream already exists: {LOG_STREAM_NAME}")

def generate_log_events(num_events=100, days_back=7):
    """Generate sample log events"""
    log_events = []
    
    # Calculate time range
    end_time = datetime.now()
    start_time = end_time - timedelta(days=days_back)
    time_diff = (end_time - start_time).total_seconds()
    
    for i in range(num_events):
        # Random timestamp within the range
        random_seconds = random.uniform(0, time_diff)
        timestamp = start_time + timedelta(seconds=random_seconds)
        timestamp_ms = int(timestamp.timestamp() * 1000)
        
        # Random log level (70% INFO, 30% ERROR)
        level = 'INFO' if random.random() < 0.7 else 'ERROR'
        
        # Random service
        service = random.choice(SERVICES)
        
        # Random message based on level
        if level == 'INFO':
            message = random.choice(INFO_MESSAGES)
        else:
            message = random.choice(ERROR_MESSAGES)
        
        # Create log entry
        log_entry = {
            'level': level,
            'name': service,
            'message': message,
            'timestamp': timestamp.isoformat(),
            'request_id': f'req-{random.randint(10000, 99999)}',
            'user_id': f'user-{random.randint(1, 1000)}'
        }
        
        log_events.append({
            'timestamp': timestamp_ms,
            'message': json.dumps(log_entry)
        })
    
    # Sort by timestamp
    log_events.sort(key=lambda x: x['timestamp'])
    
    return log_events

def put_log_events(log_events, batch_size=25):
    """
    Put log events to CloudWatch Logs in batches
    CloudWatch requires events in a batch to be within 24 hours
    """
    print(f"\nUploading {len(log_events)} log events...")
    
    # Group log events by day (to stay within 24 hour limit)
    from collections import defaultdict
    events_by_day = defaultdict(list)
    
    for event in log_events:
        # Get the date (day) from timestamp
        event_date = datetime.fromtimestamp(event['timestamp'] / 1000.0).date()
        events_by_day[event_date].append(event)
    
    print(f"Grouped into {len(events_by_day)} days")
    
    sequence_token = None
    total_uploaded = 0
    
    # Upload each day's events separately
    for day, day_events in sorted(events_by_day.items()):
        print(f"\nUploading {len(day_events)} events for {day}...")
        
        # Split day's events into smaller batches
        for i in range(0, len(day_events), batch_size):
            batch = day_events[i:i + batch_size]
            
            try:
                kwargs = {
                    'logGroupName': LOG_GROUP_NAME,
                    'logStreamName': LOG_STREAM_NAME,
                    'logEvents': batch
                }
                
                if sequence_token:
                    kwargs['sequenceToken'] = sequence_token
                
                response = logs_client.put_log_events(**kwargs)
                sequence_token = response.get('nextSequenceToken')
                
                total_uploaded += len(batch)
                print(f"  Progress: {total_uploaded}/{len(log_events)} events uploaded")
                
                # Small delay to avoid throttling
                time.sleep(0.2)
                
            except Exception as e:
                print(f"  Error uploading batch: {str(e)}")
                raise
    
    print(f"\n✅ Successfully uploaded {total_uploaded} log events!")

def main():
    """Main function"""
    print("=" * 80)
    print("CloudWatch Logs Sample Data Generator")
    print("=" * 80)
    
    print(f"\nConfiguration:")
    print(f"  Log Group: {LOG_GROUP_NAME}")
    print(f"  Log Stream: {LOG_STREAM_NAME}")
    print(f"  Region: {REGION}")
    
    # Create log group and stream
    print("\nStep 1: Creating log group and stream...")
    create_log_group_and_stream()
    
    # Generate log events
    print("\nStep 2: Generating sample log events...")
    num_events = int(input("Enter number of log events to generate (default 100): ") or "100")
    days_back = int(input("Enter days back to spread events (default 7): ") or "7")
    
    log_events = generate_log_events(num_events, days_back)
    print(f"Generated {len(log_events)} log events")
    
    # Show sample
    print("\nSample log entries:")
    for event in log_events[:3]:
        print(f"  {json.loads(event['message'])}")
    
    # Upload
    print("\nStep 3: Uploading to CloudWatch Logs...")
    confirm = input("Proceed with upload? (y/n): ")
    
    if confirm.lower() == 'y':
        put_log_events(log_events)
        
        print("\n" + "=" * 80)
        print("SUCCESS!")
        print("=" * 80)
        print(f"\nYour logs are ready at:")
        print(f"  Log Group: {LOG_GROUP_NAME}")
        print(f"  Log Stream: {LOG_STREAM_NAME}")
        print(f"\nYou can now run the Glue ETL job to process these logs.")
    else:
        print("\nUpload cancelled.")

if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        print("\n\nOperation cancelled by user.")
    except Exception as e:
        print(f"\nError: {str(e)}")
        import traceback
        traceback.print_exc()
