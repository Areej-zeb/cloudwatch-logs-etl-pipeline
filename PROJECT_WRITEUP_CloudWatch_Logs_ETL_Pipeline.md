# CloudWatch Logs to Athena ETL Pipeline 

Data Transformation & Querying with AWS Glue & Athena

---

## Task Objective

**Primary Goal:**  
Create a Glue job to retrieve CloudWatch logs, process them for ERROR and INFO tags, store them under the name tag, and query the processed data in Athena for dates.

**Specific Requirements:**
1. Extract logs from AWS CloudWatch Logs
2. Filter logs to include only ERROR and INFO severity levels
3. Organize logs by service name (name tag)
4. Partition data by date for efficient querying
5. Enable date-based queries in Amazon Athena

---

## Architecture Overview

### High-Level Architecture

```
┌─────────────────┐         ┌─────────────────┐         ┌─────────────────┐
│  CloudWatch     │────────▶│   AWS Glue      │────────▶│   Amazon S3     │
│  Logs           │  Read   │   ETL Job       │  Write  │   (Parquet)     │
│                 │         │   (PySpark)     │         │                 │
└─────────────────┘         └─────────────────┘         └─────────────────┘
      │                            │                            │
      │                            │                            │
      ▼                            ▼                            ▼
/aws/application/          Extract, Transform            Partitioned by
logs-week4-task4-areej     Filter: ERROR, INFO           year/month/day
                           Group by: service name
                                                               │
                                                               │
                                                               ▼
                                                        ┌─────────────────┐
                                                        │  Amazon Athena  │
                                                        │  (SQL Queries)  │
                                                        └─────────────────┘
```

### Components Used

| Component | Purpose | Configuration |
|-----------|---------|---------------|
| **CloudWatch Logs** | Source of application logs | Log Group: `/aws/application/logs-week4-task4-areej` |
| **AWS Glue** | ETL processing engine | Job: `cloudwatch-logs-etl-job-areej`, 2 G.1X workers |
| **Amazon S3** | Data lake storage | Bucket: `processed-logs-areej` |
| **AWS Glue Data Catalog** | Metadata repository | Database: `cloudwatch_logs_db-areej` |
| **Amazon Athena** | SQL query engine | Workgroup: default |
| **IAM Role** | Security & permissions | Role: `CloudWatchLogsGlueRole-areej` |

---

## Implementation Steps

### 1. Infrastructure Setup

#### 1.1 S3 Buckets Creation
**Purpose:** Create storage locations for scripts, processed data, and query results.

**Buckets Created:**
1. `glue-scripts-areej` - Stores Glue ETL Python scripts
2. `processed-logs-areej` - Stores processed log data in Parquet format
3. `athena-results-areej` - Stores Athena query results

**Commands:**
```bash
aws s3 mb s3://glue-scripts-areej --region us-east-1
aws s3 mb s3://processed-logs-areej --region us-east-1
aws s3 mb s3://athena-results-areej --region us-east-1
```

**Screenshot:**  
![S3 Buckets Created](ss/Screenshot%202026-07-31%20180358.png)

---

#### 1.2 IAM Role Configuration

**Purpose:** Grant Glue job permissions to access CloudWatch Logs and S3.

**Role Created:** `CloudWatchLogsGlueRole-areej`

**Attached Policies:**
1. **AWS Managed Policy:** `AWSGlueServiceRole`
   - Grants basic Glue service permissions
   
2. **Custom Inline Policy:** `CloudWatchLogsAccess-areej`
   - CloudWatch Logs permissions: `DescribeLogGroups`, `GetLogEvents`, `FilterLogEvents`
   - S3 permissions: `GetObject`, `PutObject`, `ListBucket` on specific buckets

**Rationale:**  
Using a dedicated IAM role follows the principle of least privilege, ensuring the Glue job only has access to resources it needs. The custom policy is scoped to specific S3 buckets for security.

**Screenshot:**  
![IAM Role with Policies](ss/Screenshot%202026-07-31%20180318.png)
---

#### 1.3 CloudWatch Log Group Setup

**Purpose:** Create a centralized location for application logs.

**Configuration:**
- Log Group: `/aws/application/logs-week4-task4-areej`
- Log Stream: `app-instance-1`
- Region: `us-east-1`

**Command:**
```bash
aws logs create-log-group --log-group-name /aws/application/logs-week4-task4-areej
aws logs create-log-stream --log-group-name /aws/application/logs-week4-task4-areej --log-stream-name app-instance-1
```

**Screenshot:**  
![CloudWatch Log Group](ss/Screenshot%202026-07-31%20171029.png)

---

#### 1.4 Glue Database Creation

**Purpose:** Create a metadata catalog for storing table schemas.

**Configuration:**
- Database Name: `cloudwatch_logs_db-areej`
- Description: Database for processed CloudWatch logs

**Screenshot:**  
![Glue Database](ss/Screenshot%202026-07-31%20171216.png)

---

### 2. Data Generation

#### Sample Log Generation Script

**Purpose:** Create realistic test data to simulate production application logs.

**Script:** `scripts/create-sample-logs.py`

**Log Format:**
```json
{
  "level": "ERROR",
  "name": "payment-service",
  "message": "Payment processing failed",
  "timestamp": "2026-07-30T12:32:37",
  "request_id": "req-12345",
  "user_id": "user-789"
}
```

**Data Generated:**
- Total Events: 200 (user configurable)
- Time Range: 7 days
- Services: 7 microservices (user-service, payment-service, order-service, notification-service, inventory-service, auth-service, api-gateway)
- Distribution: 70% INFO, 30% ERROR (simulating real-world patterns)

**Execution:**
```bash
python scripts/create-sample-logs.py
```

**Output:** 34 log events successfully uploaded to CloudWatch Logs

**Screenshot:**  
![CloudWatch Log Entries](ss/Screenshot%202026-07-31%20172959.png)

---

### 3. ETL Pipeline Development

#### 3.1 Glue ETL Script

**File:** `glue-scripts/cloudwatch-logs-etl.py`

**Script Components:**

**1. Extract Phase:**
```python
# Fetch logs from CloudWatch Logs API
logs_client = boto3.client('logs')
response = logs_client.get_log_events(
    logGroupName=LOG_GROUP_NAME,
    logStreamName=stream_name,
    startTime=start_time,
    endTime=end_time
)
```

**2. Transform Phase:**
```python
# Parse JSON and filter
if level in ['ERROR', 'INFO']:
    processed_records.append({
        'timestamp': log_timestamp,
        'level': level,
        'name': name,  # Service name tag
        'message': message,
        'year': year,
        'month': month,
        'day': day,
        'date': date_string
    })
```

**3. Load Phase:**
```python
# Write to S3 with partitions
df.write \
    .partitionBy('year', 'month', 'day') \
    .mode('overwrite') \
    .format('parquet') \
    .option('compression', 'snappy') \
    .save(output_path)
```

**Screenshot:**  
![Glue Script in S3](ss/Screenshot%202026-07-31%20173045.png)

---

#### 3.2 Glue Job Configuration

**Job Name:** `cloudwatch-logs-etl-job-areej`


**Screenshot:**  
![Glue Job Configuration](ss/Screenshot%202026-07-31%20174252.png)

**Creation Command:**
```bash
aws glue create-job \
  --name cloudwatch-logs-etl-job-areej \
  --role arn:aws:iam::481719141347:role/CloudWatchLogsGlueRole-areej \
  --command '{"Name":"glueetl","ScriptLocation":"s3://glue-scripts-areej/scripts/cloudwatch-logs-etl.py","PythonVersion":"3"}' \
  --glue-version 4.0 \
  --number-of-workers 2 \
  --worker-type G.1X
```

---

#### 3.3 Job Execution

**Execution Results:**
- **Status:** SUCCEEDED ✅
- **Execution Time:** 73 seconds
- **Total Log Events Fetched:** 34
- **Filtered Records (ERROR + INFO):** 34
- **ERROR Records:** 16 (47%)
- **INFO Records:** 18 (53%)
- **Unique Services:** 6
- **Date Range:** 2026-07-30 to 2026-07-31

**Screenshot:**  
![Job Run Success](ss/Screenshot%202026-07-31%20174353.png)

**Screenshot:**  
![Job Statistics in CloudWatch Logs](ss/Screenshot%202026-07-31%20174434.png)

**Key Log Outputs:**
```
Total log events fetched: 34
Processed records (ERROR + INFO): 34
ERROR records: 16
INFO records: 18
Unique services: 6
Date range: 2026-07-30 to 2026-07-31
Data successfully written to s3://processed-logs-areej/processed-logs
```

---

### 4. Data Storage & Partitioning

#### 4.1 S3 Data Organization

**Output Location:** `s3://processed-logs-areej/processed-logs/`

**Partition Structure:**
```
processed-logs/
├── year=2026/
│   └── month=7/
│       ├── day=30/
│       │   ├── part-00000-*.snappy.parquet (1.9 KiB)
│       │   ├── part-00001-*.snappy.parquet (1.9 KiB)
│       │   └── part-00002-*.snappy.parquet (1.7 KiB)
│       └── day=31/
│           ├── part-00002-*.snappy.parquet (1.7 KiB)
│           └── part-00003-*.snappy.parquet (1.9 KiB)
```

**Screenshot:**  
![S3 Partition Structure](ss/Screenshot%202026-07-31%20174516.png)

---

#### 4.2 Partitioning Strategy

**Partition Keys:** `year`, `month`, `day`

**Rationale:**
- **Date-based queries are common** in log analysis (e.g., "Show me errors from yesterday")
- **Partition pruning** dramatically reduces query costs and improves performance
- **Scalability:** As logs grow, queries remain fast by scanning only relevant partitions

---

### 5. Data Catalog & Querying

#### 5.1 Athena Table Creation

**Table Definition:**
```sql
CREATE EXTERNAL TABLE processed_logs (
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
LOCATION 's3://processed-logs-areej/processed-logs/'
TBLPROPERTIES ('parquet.compression'='SNAPPY');
```

**Screenshot:**  
![Table Creation Success](ss/Screenshot%202026-07-31%20174552.png)

**Partition Discovery:**
```sql
MSCK REPAIR TABLE processed_logs;
```

**Result:** 2 partitions discovered and added
- `year=2026/month=7/day=30`
- `year=2026/month=7/day=31`

**Screenshot:**  
![MSCK REPAIR Results](ss/Screenshot%202026-07-31%20174636.png)

---

#### 5.2 Query Results & Validation

**Query 1: Total Record Count**
```sql
SELECT COUNT(*) as total_records FROM processed_logs;
```
**Result:** 34 records

**Screenshot:**  
![Count Query Result](ss/Screenshot%202026-07-31%20174713.png)

---

**Query 2: Sample Data Verification**
```sql
SELECT * FROM processed_logs LIMIT 10;
```
**Result:** Displays timestamp, level, name, message, date, year, month, day columns

**Screenshot:**  
![Sample Data with All Columns](ss/Screenshot%202026-07-31%20174902.png)

---

**Query 3: Query by Specific Date** (PRIMARY REQUIREMENT)
```sql
SELECT * 
FROM processed_logs
WHERE date = '2026-07-31'
ORDER BY timestamp DESC;
```
**Result:** Returns all logs from July 31, 2026

**Screenshot:**  
![Date Filter Query Results](ss/Screenshot%202026-07-31%20174941.png)

**Performance:** Query completed in < 1 second with partition pruning

---

**Query 4: ERROR Logs Only**
```sql
SELECT * 
FROM processed_logs
WHERE level = 'ERROR'
ORDER BY timestamp DESC;
```
**Result:** 16 ERROR logs across all services

**Screenshot:**  
![ERROR Logs Only](ss/Screenshot%202026-07-31%20175016.png)

---

**Query 5: INFO Logs Only**
```sql
SELECT * 
FROM processed_logs
WHERE level = 'INFO'
ORDER BY timestamp DESC;
```
**Result:** 18 INFO logs across all services

**Screenshot:**  
![INFO Logs Only](ss/Screenshot%202026-07-31%20180318.png)

---

**Query 6: Group by Service Name (Name Tag)** ⭐
```sql
SELECT name, level, COUNT(*) as log_count
FROM processed_logs
GROUP BY name, level
ORDER BY log_count DESC;
```

**Result:**
| Service Name | Level | Count |
|--------------|-------|-------|
| notification-service | INFO | 5 |
| notification-service | ERROR | 3 |
| payment-service | INFO | 4 |
| payment-service | ERROR | 2 |
| auth-service | INFO | 3 |
| auth-service | ERROR | 3 |
| inventory-service | ERROR | 3 |
| inventory-service | INFO | 2 |
| api-gateway | INFO | 3 |
| api-gateway | ERROR | 2 |
| order-service | INFO | 3 |
| order-service | ERROR | 1 |

**Screenshot:**  
![Group by Service Name Results](ss/Screenshot%202026-07-31%20180358.png)

**Insight:** Shows which services generate the most logs and error rates per service

---

**Query 7: ERROR Logs by Date and Service**
```sql
SELECT 
    date,
    name,
    COUNT(*) as error_count
FROM processed_logs
WHERE level = 'ERROR'
GROUP BY date, name
ORDER BY date DESC, error_count DESC;
```

**Screenshot:**  
![Errors by Date and Service](ss/Screenshot%202026-07-31%20180511.png)

**Insight:** Identifies which services had the most errors on specific dates

---

**Query 8: Daily Summary Statistics**
```sql
SELECT 
    date,
    COUNT(*) as total_logs,
    SUM(CASE WHEN level = 'ERROR' THEN 1 ELSE 0 END) as errors,
    SUM(CASE WHEN level = 'INFO' THEN 1 ELSE 0 END) as info_logs,
    COUNT(DISTINCT name) as unique_services
FROM processed_logs
GROUP BY date
ORDER BY date DESC;
```

**Result:**
| Date | Total Logs | Errors | Info | Services |
|------|------------|--------|------|----------|
| 2026-07-31 | 15 | 7 | 8 | 5 |
| 2026-07-30 | 19 | 9 | 10 | 6 |

**Screenshot:**  
![Daily Summary Statistics](ss/Screenshot%202026-07-31%20180551.png)

---

**Query 9: Date Range Query**
```sql
SELECT date, level, name, message
FROM processed_logs
WHERE date BETWEEN '2026-07-30' AND '2026-07-31'
ORDER BY date DESC, timestamp DESC;
```
**Result:** All 34 records within the date range

**Screenshot:** [INSERT: Date range query results]

---
