-- Create external table for processed CloudWatch logs
-- This table points to the Parquet files in S3 with date partitions

CREATE EXTERNAL TABLE IF NOT EXISTS cloudwatch_logs_db.processed_logs (
    timestamp TIMESTAMP,
    level STRING,
    name STRING,
    message STRING,
    date STRING
)
PARTITIONED BY (
    year STRING,
    month STRING,
    day STRING
)
STORED AS PARQUET
LOCATION 's3://your-project-processed-logs/processed-logs/'
TBLPROPERTIES (
    'parquet.compression'='SNAPPY',
    'projection.enabled'='true',
    'projection.year.type'='integer',
    'projection.year.range'='2020,2030',
    'projection.month.type'='integer',
    'projection.month.range'='1,12',
    'projection.month.digits'='2',
    'projection.day.type'='integer',
    'projection.day.range'='1,31',
    'projection.day.digits'='2',
    'storage.location.template'='s3://your-project-processed-logs/processed-logs/year=${year}/month=${month}/day=${day}'
);

-- If not using partition projection, you need to discover partitions:
-- MSCK REPAIR TABLE cloudwatch_logs_db.processed_logs;

-- Or add partitions manually:
-- ALTER TABLE cloudwatch_logs_db.processed_logs ADD 
-- PARTITION (year='2024', month='01', day='15') 
-- LOCATION 's3://your-project-processed-logs/processed-logs/year=2024/month=01/day=15/';

-- Verify table creation
DESCRIBE cloudwatch_logs_db.processed_logs;

-- Show partitions
SHOW PARTITIONS cloudwatch_logs_db.processed_logs;
