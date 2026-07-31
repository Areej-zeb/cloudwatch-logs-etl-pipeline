# Architecture Diagram

## High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                        Data Pipeline Overview                            │
└─────────────────────────────────────────────────────────────────────────┘

┌──────────────────┐         ┌──────────────────┐         ┌──────────────┐
│                  │         │                  │         │              │
│   CloudWatch     │────────▶│   AWS Glue       │────────▶│   Amazon S3  │
│   Logs           │  Read   │   ETL Job        │  Write  │  (Parquet)   │
│                  │         │   (PySpark)      │         │              │
└──────────────────┘         └──────────────────┘         └──────────────┘
      │                             │                            │
      │                             │                            │
      ▼                             ▼                            ▼
/aws/application/           Extract, Transform         s3://bucket/
  sample-app/               Filter: ERROR, INFO         processed-logs/
                           Group by: name tag            year=2024/
                           Partition: date                month=01/
                                                           day=15/
                                                            *.parquet

                                                         │
                                                         │ Query
                                                         ▼
                                                  ┌──────────────┐
                                                  │              │
                                                  │   Amazon     │
                                                  │   Athena     │
                                                  │   (SQL)      │
                                                  │              │
                                                  └──────────────┘
```

## Detailed Component Flow

```
┌────────────────────────────────────────────────────────────────────────────┐
│ PHASE 1: DATA INGESTION                                                    │
├────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Applications/Services                                                      │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐                       │
│  │ user-service│  │payment-svc  │  │ order-svc   │                       │
│  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘                       │
│         │                 │                 │                               │
│         └─────────────────┴─────────────────┘                              │
│                           │                                                 │
│                           ▼                                                 │
│            ┌──────────────────────────────┐                                │
│            │   CloudWatch Logs            │                                │
│            │   /aws/application/sample-app│                                │
│            │                               │                                │
│            │  Log Entry Example:          │                                │
│            │  {                            │                                │
│            │    "level": "ERROR",          │                                │
│            │    "name": "payment-service", │                                │
│            │    "message": "Failed...",    │                                │
│            │    "timestamp": "2024-..."    │                                │
│            │  }                            │                                │
│            └──────────────────────────────┘                                │
└────────────────────────────────────────────────────────────────────────────┘

┌────────────────────────────────────────────────────────────────────────────┐
│ PHASE 2: ETL PROCESSING (AWS GLUE)                                         │
├────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  ┌──────────────────────────────────────────────────────────┐             │
│  │  AWS Glue Job: cloudwatch-logs-etl-job                   │             │
│  │  ┌────────────────────────────────────────────────────┐  │             │
│  │  │                                                     │  │             │
│  │  │  STEP 1: EXTRACT                                   │  │             │
│  │  │  ─────────────────────────────────────────────     │  │             │
│  │  │  • Connect to CloudWatch Logs API                  │  │             │
│  │  │  • Fetch logs from log group                       │  │             │
│  │  │  • Retrieve last N days of data                    │  │             │
│  │  │                                                     │  │             │
│  │  │  STEP 2: TRANSFORM                                 │  │             │
│  │  │  ─────────────────────────────────────────────     │  │             │
│  │  │  • Parse JSON log messages                         │  │             │
│  │  │  • Filter: Keep only ERROR and INFO                │  │             │
│  │  │  • Extract fields:                                 │  │             │
│  │  │    - timestamp                                     │  │             │
│  │  │    - level (ERROR/INFO)                            │  │             │
│  │  │    - name (service name)                           │  │             │
│  │  │    - message                                       │  │             │
│  │  │  • Add partition columns:                          │  │             │
│  │  │    - year, month, day                              │  │             │
│  │  │  • Create Spark DataFrame                          │  │             │
│  │  │                                                     │  │             │
│  │  │  STEP 3: LOAD                                      │  │             │
│  │  │  ─────────────────────────────────────────────     │  │             │
│  │  │  • Write to S3 in Parquet format                   │  │             │
│  │  │  • Partition by year/month/day                     │  │             │
│  │  │  • Compress with Snappy                            │  │             │
│  │  │                                                     │  │             │
│  │  └────────────────────────────────────────────────────┘  │             │
│  └──────────────────────────────────────────────────────────┘             │
│                                                                             │
└────────────────────────────────────────────────────────────────────────────┘

┌────────────────────────────────────────────────────────────────────────────┐
│ PHASE 3: STORAGE (AMAZON S3)                                               │
├────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  s3://processed-logs-bucket/                                               │
│    └── processed-logs/                                                     │
│          ├── year=2024/                                                    │
│          │     ├── month=01/                                               │
│          │     │     ├── day=15/                                           │
│          │     │     │     ├── part-00000.snappy.parquet                   │
│          │     │     │     └── part-00001.snappy.parquet                   │
│          │     │     ├── day=16/                                           │
│          │     │     │     └── part-00000.snappy.parquet                   │
│          │     │     └── day=17/                                           │
│          │     │           └── part-00000.snappy.parquet                   │
│          │     └── month=02/                                               │
│          │           └── day=01/                                           │
│          │                 └── part-00000.snappy.parquet                   │
│          └── [more partitions...]                                          │
│                                                                             │
│  Parquet File Schema:                                                      │
│  ┌──────────────────────────────────────┐                                 │
│  │ timestamp  | level | name  | message │                                 │
│  ├──────────────────────────────────────┤                                 │
│  │ 2024-01-15 | ERROR | auth  | Failed  │                                 │
│  │ 2024-01-15 | INFO  | order | Success │                                 │
│  │ ...        | ...   | ...   | ...     │                                 │
│  └──────────────────────────────────────┘                                 │
│                                                                             │
└────────────────────────────────────────────────────────────────────────────┘

┌────────────────────────────────────────────────────────────────────────────┐
│ PHASE 4: DATA CATALOG (AWS GLUE)                                           │
├────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Glue Data Catalog                                                         │
│  ┌──────────────────────────────────────────────────────┐                 │
│  │ Database: cloudwatch_logs_db                         │                 │
│  │                                                       │                 │
│  │   Table: processed_logs                              │                 │
│  │   ├── Columns:                                       │                 │
│  │   │   - timestamp (TIMESTAMP)                        │                 │
│  │   │   - level (STRING)                               │                 │
│  │   │   - name (STRING)                                │                 │
│  │   │   - message (STRING)                             │                 │
│  │   │   - date (STRING)                                │                 │
│  │   │                                                  │                 │
│  │   ├── Partitions:                                    │                 │
│  │   │   - year (STRING)                                │                 │
│  │   │   - month (STRING)                               │                 │
│  │   │   - day (STRING)                                 │                 │
│  │   │                                                  │                 │
│  │   ├── Format: Parquet                                │                 │
│  │   ├── Compression: Snappy                            │                 │
│  │   ├── Location: s3://.../processed-logs/            │                 │
│  │   └── Partition Projection: Enabled                  │                 │
│  └──────────────────────────────────────────────────────┘                 │
│                                                                             │
└────────────────────────────────────────────────────────────────────────────┘

┌────────────────────────────────────────────────────────────────────────────┐
│ PHASE 5: QUERYING (AMAZON ATHENA)                                          │
├────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Amazon Athena                                                             │
│  ┌──────────────────────────────────────────────────────┐                 │
│  │                                                       │                 │
│  │  SQL Query:                                          │                 │
│  │  SELECT * FROM processed_logs                        │                 │
│  │  WHERE date = '2024-01-15'                           │                 │
│  │    AND level = 'ERROR'                               │                 │
│  │  ORDER BY timestamp DESC;                            │                 │
│  │                                                       │                 │
│  │  ┌────────────────────────────────────────┐         │                 │
│  │  │ Query Execution:                       │         │                 │
│  │  │ 1. Use Glue Catalog for schema         │         │                 │
│  │  │ 2. Identify S3 partitions (year=2024,  │         │                 │
│  │  │    month=01, day=15)                   │         │                 │
│  │  │ 3. Scan only relevant Parquet files    │         │                 │
│  │  │ 4. Apply filter: level='ERROR'         │         │                 │
│  │  │ 5. Return results                      │         │                 │
│  │  └────────────────────────────────────────┘         │                 │
│  │                                                       │                 │
│  │  Results:                                            │                 │
│  │  ┌───────────┬───────┬─────────┬────────────┐       │                 │
│  │  │ timestamp │ level │  name   │  message   │       │                 │
│  │  ├───────────┼───────┼─────────┼────────────┤       │                 │
│  │  │ 10:31:00  │ ERROR │ payment │ Failed...  │       │                 │
│  │  │ 10:45:00  │ ERROR │ auth    │ Timeout... │       │                 │
│  │  └───────────┴───────┴─────────┴────────────┘       │                 │
│  └──────────────────────────────────────────────────────┘                 │
│                                                                             │
└────────────────────────────────────────────────────────────────────────────┘
```

## IAM Permissions Flow

```
┌────────────────────────────────────────────────────────┐
│ IAM Role: CloudWatchLogsGlueRole                       │
├────────────────────────────────────────────────────────┤
│                                                         │
│  Trusted Entity: glue.amazonaws.com                    │
│                                                         │
│  Managed Policies:                                     │
│  • AWSGlueServiceRole                                  │
│                                                         │
│  Custom Policies:                                      │
│  ┌─────────────────────────────────────────┐          │
│  │ CloudWatch Logs Permissions:            │          │
│  │ • logs:DescribeLogGroups                │          │
│  │ • logs:DescribeLogStreams               │          │
│  │ • logs:GetLogEvents                     │          │
│  │ • logs:FilterLogEvents                  │          │
│  └─────────────────────────────────────────┘          │
│                                                         │
│  ┌─────────────────────────────────────────┐          │
│  │ S3 Permissions:                         │          │
│  │ • s3:GetObject                          │          │
│  │ • s3:PutObject                          │          │
│  │ • s3:DeleteObject                       │          │
│  │ • s3:ListBucket                         │          │
│  │                                          │          │
│  │ Resources:                               │          │
│  │ • glue-scripts-bucket/*                 │          │
│  │ • processed-logs-bucket/*               │          │
│  └─────────────────────────────────────────┘          │
│                                                         │
└────────────────────────────────────────────────────────┘
```

## Data Transformation Details

```
┌─────────────────────────────────────────────────────────────────┐
│ INPUT (CloudWatch Logs)                                          │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│ {                                                                │
│   "timestamp": 1704456000000,                                   │
│   "message": "{\"level\":\"ERROR\",                             │
│                 \"name\":\"payment-service\",                    │
│                 \"message\":\"Payment failed\",                  │
│                 \"timestamp\":\"2024-01-15T10:30:00Z\"}"        │
│ }                                                                │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
                    ┌──────────────────┐
                    │   Parse JSON     │
                    │   Extract Fields │
                    │   Filter Level   │
                    │   Add Partitions │
                    └──────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│ OUTPUT (Parquet)                                                 │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│ ┌──────────────┬───────┬─────────────────┬──────────────────┐  │
│ │  timestamp   │ level │      name       │    message       │  │
│ ├──────────────┼───────┼─────────────────┼──────────────────┤  │
│ │ 2024-01-15   │ ERROR │ payment-service │ Payment failed   │  │
│ │  10:30:00    │       │                 │                  │  │
│ └──────────────┴───────┴─────────────────┴──────────────────┘  │
│                                                                  │
│ Partition: year=2024/month=01/day=15                            │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘
```

## Query Performance Optimization

```
┌──────────────────────────────────────────────────────────────┐
│ QUERY PERFORMANCE WITH PARTITIONS                             │
├──────────────────────────────────────────────────────────────┤
│                                                               │
│ ❌ SLOW QUERY (Full Table Scan):                             │
│    SELECT * FROM processed_logs                              │
│    WHERE level = 'ERROR';                                    │
│                                                               │
│    Scans: ALL partitions                                     │
│    Cost: High                                                │
│    Time: Slow                                                │
│                                                               │
├──────────────────────────────────────────────────────────────┤
│                                                               │
│ ✅ FAST QUERY (Partition Pruning):                           │
│    SELECT * FROM processed_logs                              │
│    WHERE date = '2024-01-15'                                 │
│      AND level = 'ERROR';                                    │
│                                                               │
│    Scans: ONLY year=2024/month=01/day=15                     │
│    Cost: Low                                                 │
│    Time: Fast                                                │
│                                                               │
└──────────────────────────────────────────────────────────────┘
```

## System Timeline

```
Day 1: Setup
├─ 00:00 - Create S3 buckets
├─ 00:05 - Create IAM role
├─ 00:10 - Create CloudWatch log group
├─ 00:15 - Generate sample logs
├─ 00:20 - Upload Glue script
├─ 00:25 - Create Glue database
└─ 00:30 - Create Glue job

Day 1: First Run
├─ 00:35 - Run Glue job
├─ 00:40 - Job processing (5-10 min)
├─ 00:45 - Data written to S3
├─ 00:50 - Create Athena table
└─ 01:00 - First queries successful

Daily Operations (Automated)
├─ 02:00 AM - Scheduled Glue job runs
├─ 02:10 AM - Processes previous day's logs
├─ 02:15 AM - New partitions available
└─ 02:20 AM - Ready for querying
```
