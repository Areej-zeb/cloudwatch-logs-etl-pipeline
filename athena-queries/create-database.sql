-- Create Glue database for CloudWatch logs
-- This database will store metadata about our processed logs

CREATE DATABASE IF NOT EXISTS cloudwatch_logs_db
COMMENT 'Database for processed CloudWatch logs'
LOCATION 's3://your-project-processed-logs/';

-- Verify database creation
SHOW DATABASES LIKE 'cloudwatch_logs_db';
