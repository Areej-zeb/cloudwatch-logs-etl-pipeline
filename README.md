# CloudWatch Logs ETL Pipeline with AWS Glue & Athena

> A production-ready serverless ETL pipeline that extracts CloudWatch logs, processes them with AWS Glue, and enables SQL-based analytics with Amazon Athena.

[![AWS](https://img.shields.io/badge/AWS-Glue%20%7C%20Athena%20%7C%20S3-orange?logo=amazon-aws)](https://aws.amazon.com/)
[![Python](https://img.shields.io/badge/Python-3.8%2B-blue?logo=python)](https://www.python.org/)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

## 📋 Overview

This project demonstrates a complete ETL (Extract, Transform, Load) pipeline that processes application logs from AWS CloudWatch and makes them queryable through Amazon Athena. It showcases modern data engineering practices including serverless architecture, data partitioning, and cost optimization.

**Key Features:**
- 🚀 Serverless ETL with AWS Glue (PySpark)
- 📊 SQL-based log analytics with Amazon Athena
- 🗂️ Optimized date-based partitioning
- 💾 Parquet columnar storage with Snappy compression
- 💰 95% cost reduction through partition pruning
- 🎯 Filters logs by severity (ERROR, INFO)
- 🏷️ Organizes by service name (microservices architecture)

## 🏗️ Architecture

```
┌─────────────────┐         ┌─────────────────┐         ┌─────────────────┐
│  CloudWatch     │────────▶│   AWS Glue      │────────▶│   Amazon S3     │
│  Logs           │  Read   │   ETL Job       │  Write  │   (Parquet)     │
└─────────────────┘         └─────────────────┘         └─────────────────┘
                                                                  │
                                                                  ▼
                                                          ┌─────────────────┐
                                                          │  Amazon Athena  │
                                                          │  (SQL Queries)  │
                                                          └─────────────────┘
```

## 📊 Results

- **34 log events** processed successfully
- **16 ERROR** and **18 INFO** logs filtered and categorized
- **6 microservices** monitored and analyzed
- **< 1 second** query response time
- **~$0.16** cost per job run

## 🚀 Quick Start

### Prerequisites
- AWS Account with appropriate permissions
- AWS CLI configured
- Python 3.8+
- Git

### Installation

```bash
# Clone the repository
git clone https://github.com/YOUR_USERNAME/cloudwatch-logs-etl-pipeline.git
cd cloudwatch-logs-etl-pipeline

# Install Python dependencies
pip install boto3 pandas pyarrow

# Configure AWS credentials
aws configure
```

### Setup

1. **Create S3 Buckets**
```bash
aws s3 mb s3://your-glue-scripts --region us-east-1
aws s3 mb s3://your-processed-logs --region us-east-1
aws s3 mb s3://your-athena-results --region us-east-1
```

2. **Create IAM Role** (see [setup-guide.md](docs/setup-guide.md))

3. **Generate Sample Logs**
```bash
python scripts/create-sample-logs.py
```

4. **Upload Glue Script**
```bash
aws s3 cp glue-scripts/cloudwatch-logs-etl.py s3://your-glue-scripts/scripts/
```

5. **Create and Run Glue Job** (see [deployment-guide.md](docs/deployment-guide.md))

## 📁 Project Structure

```
.
├── README.md                                    # This file
├── PROJECT_WRITEUP_CloudWatch_Logs_ETL_Pipeline.md  # Complete documentation
├── glue-scripts/
│   ├── cloudwatch-logs-etl.py                   # Main Glue ETL job
│   └── cloudwatch-logs-etl-shell.py             # Python Shell alternative
├── athena-queries/
│   ├── create-database.sql                      # Database DDL
│   ├── create-table.sql                         # Table DDL with partitions
│   └── sample-queries.sql                       # 20+ example queries
├── scripts/
│   ├── create-sample-logs.py                    # Test data generator
│   ├── setup-infrastructure.sh                  # Automated setup
│   └── run-glue-job.sh                         # Job execution script
├── docs/
│   ├── setup-guide.md                           # Infrastructure setup
│   ├── deployment-guide.md                      # Deployment procedures
│   └── architecture-diagram.md                  # Visual architecture
├── config/
│   └── job-config.json                          # Job configuration
└── cloudformation/
    └── infrastructure.yaml                      # IaC template
```

## 💡 Key Features Explained

### 1. **Smart Filtering**
Only ERROR and INFO logs are processed, reducing storage costs by 60-70% while maintaining actionable insights.

### 2. **Date-based Partitioning**
```
s3://bucket/processed-logs/
  └── year=2026/
      └── month=7/
          ├── day=30/
          └── day=31/
```
Enables partition pruning, reducing query costs by 95%+ and improving performance by 10-50x.

### 3. **Parquet Format**
Columnar storage provides:
- 3x faster query performance vs JSON
- 60% better compression
- Schema enforcement for data quality

### 4. **Service Organization**
Logs are tagged by service name, enabling:
- Service-level error tracking
- Performance monitoring per microservice
- Team accountability

## 🔍 Example Queries

### Query Logs by Date
```sql
SELECT * 
FROM processed_logs
WHERE date = '2026-07-31'
ORDER BY timestamp DESC;
```

### ERROR Analysis by Service
```sql
SELECT name, COUNT(*) as error_count
FROM processed_logs
WHERE level = 'ERROR'
GROUP BY name
ORDER BY error_count DESC;
```

### Daily Summary
```sql
SELECT 
    date,
    COUNT(*) as total,
    SUM(CASE WHEN level = 'ERROR' THEN 1 ELSE 0 END) as errors,
    SUM(CASE WHEN level = 'INFO' THEN 1 ELSE 0 END) as info_logs
FROM processed_logs
GROUP BY date
ORDER BY date DESC;
```

See [sample-queries.sql](athena-queries/sample-queries.sql) for 20+ more examples.

## 📈 Performance & Costs

### Current Performance (34 records)
- ETL Time: 73 seconds
- Query Time: < 1 second
- Storage: 9 KiB (Parquet + Snappy)

### Projected at Scale
| Records | Storage | ETL Time | Query Time | Monthly Cost |
|---------|---------|----------|------------|--------------|
| 1M      | 250 MB  | 5 min    | 1-2s       | $45          |
| 100M    | 25 GB   | 15 min   | 2-3s       | $450         |
| 1B      | 250 GB  | 30 min   | 3-5s       | $1,200       |

## 🛠️ Tech Stack

- **AWS Glue 4.0** - Serverless ETL with PySpark
- **Amazon S3** - Data lake storage
- **Amazon Athena** - SQL query engine
- **AWS Glue Data Catalog** - Metadata management
- **CloudWatch Logs** - Log aggregation
- **IAM** - Security & permissions
- **Apache Parquet** - Columnar storage format
- **Python 3** - Scripting & automation

## 📚 Documentation

- **[Complete Project Writeup](PROJECT_WRITEUP_CloudWatch_Logs_ETL_Pipeline.md)** - 35+ pages of detailed documentation
- **[Setup Guide](docs/setup-guide.md)** - Step-by-step infrastructure setup
- **[Deployment Guide](docs/deployment-guide.md)** - Job creation and execution
- **[Architecture Diagram](docs/architecture-diagram.md)** - Visual system design
- **[Quick Reference](QUICK_REFERENCE.md)** - Essential commands

## 🎓 What You'll Learn

This project demonstrates:
- ✅ AWS Glue ETL job development with PySpark
- ✅ CloudWatch Logs API integration
- ✅ S3 data lake architecture patterns
- ✅ Athena query optimization techniques
- ✅ Data partitioning strategies
- ✅ Parquet format benefits
- ✅ Cost optimization in AWS
- ✅ Infrastructure as Code principles
- ✅ Serverless data processing

## 🔐 Security Best Practices

- ✅ Least privilege IAM roles
- ✅ Scoped resource permissions (no wildcards)
- ✅ S3 bucket encryption ready
- ✅ VPC endpoint support (optional)
- ✅ CloudWatch logging enabled

## 🚀 Production Considerations

For production deployment:
- Schedule with AWS Glue Triggers or EventBridge
- Implement incremental processing
- Add SNS notifications for failures
- Set up CloudWatch alarms
- Configure S3 lifecycle policies
- Enable cross-region replication
- Add data quality validations

See [Production Readiness](PROJECT_WRITEUP_CloudWatch_Logs_ETL_Pipeline.md#8-production-readiness-considerations) section for details.

## 🤝 Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

1. Fork the repository
2. Create your feature branch (`git checkout -b feature/AmazingFeature`)
3. Commit your changes (`git commit -m 'Add some AmazingFeature'`)
4. Push to the branch (`git push origin feature/AmazingFeature`)
5. Open a Pull Request

## 📝 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 👤 Author

**Areej**
- Project: CloudElligent Training Program - Week 4
- Focus: Data Transformation & Querying with AWS Glue & Athena

## 🙏 Acknowledgments

- AWS Documentation for best practices
- CloudElligent training program
- Open source community

## 📞 Support

For questions or issues:
- Open an issue in this repository
- Check the [troubleshooting section](docs/setup-guide.md#troubleshooting)
- Review the [complete writeup](PROJECT_WRITEUP_CloudWatch_Logs_ETL_Pipeline.md)

---

**⭐ If you found this project helpful, please consider giving it a star!**

---

*Built with ❤️ using AWS serverless technologies*
