-- Sample Athena Queries for CloudWatch Logs Analysis
-- Replace date values with your actual data dates

-- ============================================================
-- Basic Queries
-- ============================================================

-- 1. Count total records
SELECT COUNT(*) as total_records
FROM cloudwatch_logs_db.processed_logs;

-- 2. View sample data
SELECT *
FROM cloudwatch_logs_db.processed_logs
LIMIT 10;

-- ============================================================
-- Queries by Date
-- ============================================================

-- 3. Query logs for a specific date
SELECT *
FROM cloudwatch_logs_db.processed_logs
WHERE year = '2024'
  AND month = '01'
  AND day = '15'
ORDER BY timestamp DESC;

-- 4. Query logs for a date range
SELECT *
FROM cloudwatch_logs_db.processed_logs
WHERE date BETWEEN '2024-01-15' AND '2024-01-20'
ORDER BY timestamp DESC;

-- 5. Query logs for last 7 days (use current date)
SELECT *
FROM cloudwatch_logs_db.processed_logs
WHERE date >= DATE_FORMAT(CURRENT_DATE - INTERVAL '7' DAY, '%Y-%m-%d')
ORDER BY timestamp DESC;

-- 6. Count logs by date
SELECT date, COUNT(*) as log_count
FROM cloudwatch_logs_db.processed_logs
GROUP BY date
ORDER BY date DESC;

-- ============================================================
-- Queries by Log Level (ERROR/INFO)
-- ============================================================

-- 7. Get all ERROR logs
SELECT *
FROM cloudwatch_logs_db.processed_logs
WHERE level = 'ERROR'
ORDER BY timestamp DESC;

-- 8. Get all INFO logs
SELECT *
FROM cloudwatch_logs_db.processed_logs
WHERE level = 'INFO'
ORDER BY timestamp DESC;

-- 9. Count logs by level
SELECT level, COUNT(*) as count
FROM cloudwatch_logs_db.processed_logs
GROUP BY level
ORDER BY count DESC;

-- 10. ERROR vs INFO by date
SELECT 
    date,
    level,
    COUNT(*) as count
FROM cloudwatch_logs_db.processed_logs
GROUP BY date, level
ORDER BY date DESC, level;

-- ============================================================
-- Queries by Name Tag
-- ============================================================

-- 11. Get logs for specific service name
SELECT *
FROM cloudwatch_logs_db.processed_logs
WHERE name = 'user-service'
ORDER BY timestamp DESC;

-- 12. Count logs by service name
SELECT name, COUNT(*) as log_count
FROM cloudwatch_logs_db.processed_logs
GROUP BY name
ORDER BY log_count DESC;

-- 13. ERROR logs by service name
SELECT name, COUNT(*) as error_count
FROM cloudwatch_logs_db.processed_logs
WHERE level = 'ERROR'
GROUP BY name
ORDER BY error_count DESC;

-- 14. Service activity by date
SELECT 
    date,
    name,
    COUNT(*) as activity_count
FROM cloudwatch_logs_db.processed_logs
GROUP BY date, name
ORDER BY date DESC, activity_count DESC;

-- ============================================================
-- Advanced Queries
-- ============================================================

-- 15. Top 10 most frequent error messages
SELECT 
    message,
    COUNT(*) as frequency
FROM cloudwatch_logs_db.processed_logs
WHERE level = 'ERROR'
GROUP BY message
ORDER BY frequency DESC
LIMIT 10;

-- 16. Services with highest error rate
SELECT 
    name,
    SUM(CASE WHEN level = 'ERROR' THEN 1 ELSE 0 END) as error_count,
    SUM(CASE WHEN level = 'INFO' THEN 1 ELSE 0 END) as info_count,
    CAST(SUM(CASE WHEN level = 'ERROR' THEN 1 ELSE 0 END) AS DOUBLE) / COUNT(*) * 100 as error_rate
FROM cloudwatch_logs_db.processed_logs
GROUP BY name
ORDER BY error_rate DESC;

-- 17. Hourly log volume
SELECT 
    DATE_FORMAT(timestamp, '%Y-%m-%d %H:00:00') as hour,
    level,
    COUNT(*) as count
FROM cloudwatch_logs_db.processed_logs
GROUP BY DATE_FORMAT(timestamp, '%Y-%m-%d %H:00:00'), level
ORDER BY hour DESC;

-- 18. ERROR logs for specific date range and service
SELECT *
FROM cloudwatch_logs_db.processed_logs
WHERE level = 'ERROR'
  AND name = 'payment-service'
  AND date BETWEEN '2024-01-15' AND '2024-01-20'
ORDER BY timestamp DESC;

-- 19. Daily summary statistics
SELECT 
    date,
    COUNT(*) as total_logs,
    SUM(CASE WHEN level = 'ERROR' THEN 1 ELSE 0 END) as errors,
    SUM(CASE WHEN level = 'INFO' THEN 1 ELSE 0 END) as info_logs,
    COUNT(DISTINCT name) as unique_services
FROM cloudwatch_logs_db.processed_logs
GROUP BY date
ORDER BY date DESC;

-- 20. Search logs by message content
SELECT *
FROM cloudwatch_logs_db.processed_logs
WHERE message LIKE '%failed%'
  OR message LIKE '%error%'
ORDER BY timestamp DESC
LIMIT 100;

-- ============================================================
-- Performance Optimization Tips
-- ============================================================

-- Always include partition columns (year, month, day) in WHERE clause
-- This reduces the amount of data scanned and improves query performance

-- Good query (uses partitions):
SELECT COUNT(*) 
FROM cloudwatch_logs_db.processed_logs
WHERE year = '2024' AND month = '01' AND day = '15';

-- Better query (uses date which maps to partitions):
SELECT COUNT(*) 
FROM cloudwatch_logs_db.processed_logs
WHERE date = '2024-01-15';

-- Avoid SELECT * on large datasets - specify only needed columns
SELECT timestamp, level, name, message
FROM cloudwatch_logs_db.processed_logs
WHERE date = '2024-01-15'
LIMIT 1000;
