# Real-Time Stock Market Data Pipeline using Apache Kafka and AWS

This project demonstrates an event-driven data pipeline that simulates a stock-market data stream, publishes events through Apache Kafka, stores consumed records in Amazon S3, and makes the data available for SQL analytics using AWS Glue and Amazon Athena.



> **Repository scope:** This repository contains the Python Kafka producer and consumer notebooks. The Kafka broker, EC2 instance, S3 bucket, AWS Glue Crawler, Glue Data Catalog, and Athena resources are provisioned/configured separately in AWS.

## Architecture

The architecture below represents the project flow shown in the original project diagram.

```mermaid
flowchart LR
    DATA[("CSV Dataset")] --> APP["Python Stock Market<br/>App Simulation<br/>(Pandas)"]
    APP --> PROD["Kafka Producer<br/>(kafka-python)"]
    PROD --> KAFKA[("Apache Kafka<br/>Broker on Amazon EC2")]
    KAFKA --> CONS["Kafka Consumer<br/>(Python)"]
    CONS -->|"Boto3 / S3 PutObject"| S3[("Amazon S3<br/>JSON event objects")]
    S3 --> CRAWLER["AWS Glue Crawler"]
    CRAWLER --> CATALOG[("AWS Glue<br/>Data Catalog")]
    CATALOG --> ATHENA["Amazon Athena<br/>SQL Analytics"]

    classDef source fill:#e8f1fb,stroke:#3973ac,color:#172b4d
    classDef process fill:#f2f2f2,stroke:#777,color:#222
    classDef storage fill:#e8f5e9,stroke:#39834a,color:#163b20
    classDef analytics fill:#f3eaff,stroke:#7950a8,color:#302044

    class DATA,S3,KAFKA,CATALOG storage
    class APP,PROD,CONS,CRAWLER process
    class ATHENA analytics
```

### Architecture walkthrough

1. **Dataset:** A CSV file (`indexProcessed.csv`) supplies stock market records.
2. **Python stock market app simulation:** Pandas reads the CSV. The producer simulation selects a random row at a configured interval to mimic a stream of stock-market events.
3. **Kafka Producer:** The Python producer serializes each record as JSON and publishes it to the Kafka topic `demo_test` (configurable).
4. **Apache Kafka on Amazon EC2:** The Kafka broker receives and buffers the events. The producer and consumer communicate with the broker over the configured bootstrap address.
5. **Kafka Consumer:** The Python consumer subscribes to the topic, deserializes each event, and sends it to Amazon S3 using the AWS SDK for Python (Boto3).
6. **Amazon S3:** Stores the incoming events as JSON objects.
7. **AWS Glue Crawler:** Scans the S3 data and discovers its schema.
8. **AWS Glue Data Catalog:** Stores the table metadata discovered by the crawler.
9. **Amazon Athena:** Queries the cataloged S3 data using SQL.

## Technology stack

| Technology | Purpose |
|---|---|
| Python | Producer and consumer application logic |
| Pandas | Reads the stock market CSV dataset |
| Apache Kafka | Event streaming and decoupling producer from consumer |
| `kafka-python` | Python Kafka client |
| Amazon EC2 | Hosts the Kafka broker in the tutorial architecture |
| Amazon S3 | Stores consumed stock events as JSON |
| Boto3 | Writes events to S3 using the AWS SDK for Python |
| AWS Glue Crawler | Infers schema from S3 objects |
| AWS Glue Data Catalog | Stores table and schema metadata |
| Amazon Athena | SQL analytics over data in S3 |

## Repository structure

```text
stock-market-kafka-project/
├── README.md
├── requirements.txt
├── .gitignore
├── notebooks/
│   ├── KafkaProducer_Modernized.ipynb
│   └── KafkaConsumer_Modernized.ipynb
└── data/
    └── indexProcessed.csv
```

The CSV dataset is not included in this repository. Add the dataset to `data/indexProcessed.csv` or set the `STOCK_DATA_FILE` environment variable to its location.

## Prerequisites

- Python 3.10 or newer.
- A running Apache Kafka broker and an existing Kafka topic (default: `demo_test`).
- A reachable broker endpoint from the machine running the notebooks.
- An AWS account and an S3 bucket.
- An AWS identity permitted to write objects to the destination S3 bucket.
- The source CSV dataset.
- For the full analytics flow: AWS Glue permissions to create/run a crawler and update the Data Catalog, plus Athena permissions to query the cataloged data.

## Setup

### 1. Clone the repository

```bash
git clone <your-repository-url>
cd <your-repository-folder>
```

### 2. Create a virtual environment

```bash
python -m venv .venv
```

Activate it:

**macOS/Linux**
```bash
source .venv/bin/activate
```

**Windows PowerShell**
```powershell
.venv\Scripts\Activate.ps1
```

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

### 4. Add the dataset

Place the CSV file at:

```text
data/indexProcessed.csv
```

Or set `STOCK_DATA_FILE` to the full path of the CSV.

### 5. Configure Kafka and AWS

Set the following environment variables before starting the notebooks.

**macOS/Linux**
```bash
export KAFKA_BOOTSTRAP_SERVERS="your-ec2-public-dns-or-ip:9092"
export KAFKA_TOPIC="demo_test"
export S3_BUCKET="your-destination-bucket"
export AWS_REGION="us-east-1"
```

**Windows PowerShell**
```powershell
$env:KAFKA_BOOTSTRAP_SERVERS="your-ec2-public-dns-or-ip:9092"
$env:KAFKA_TOPIC="demo_test"
$env:S3_BUCKET="your-destination-bucket"
$env:AWS_REGION="us-east-1"
```

Optional settings:

```bash
STOCK_DATA_FILE=data/indexProcessed.csv
PUBLISH_INTERVAL_SECONDS=1
KAFKA_GROUP_ID=stock-market-s3-consumer
```

The notebooks default to `localhost:9092` for local development. In the EC2-based setup, use an address reachable from the notebook environment. Kafka's `advertised.listeners`, EC2 security group, network ACL, and host firewall must be configured consistently. Do not expose Kafka publicly without appropriate network restrictions and authentication/TLS.

### 6. Configure AWS credentials securely

The consumer uses Boto3's standard credential provider chain. Prefer an IAM role/instance profile when running on AWS. For local development, configure an AWS CLI profile or another approved credential mechanism.

The AWS identity needs permission to write objects to the destination bucket/prefix (for example, `s3:PutObject`). Use least-privilege IAM policies. Never hardcode AWS access keys in notebooks or commit credentials, `.env` files, private keys, or AWS credential files.

## Run the pipeline

1. Start the Kafka broker and ensure the `demo_test` topic exists.
2. Open `KafkaConsumer_Modernized.ipynb` and run the cells. The consumer will wait for messages.
3. Open `KafkaProducer_Modernized.ipynb` and run the cells. The producer continuously publishes randomly selected CSV rows.
4. Verify that JSON objects are appearing in the configured S3 bucket.
5. Interrupt the producer notebook cell to stop publishing.
6. Interrupt the consumer notebook cell to stop consuming.

Start the consumer before the producer so it is ready to receive events. A new consumer group starts from the earliest retained message because `auto_offset_reset="earliest"` is configured. Existing groups resume from their committed offsets.

## S3 output structure

The consumer writes each event to an S3 key based on the Kafka topic, partition, and offset:

```text
s3://<bucket-name>/
└── stock-market/
    └── topic=<topic>/
        └── partition=<partition>/
            └── stock_market_<offset>.json
```

Using the Kafka partition and offset makes each object traceable to its source record. If Kafka redelivers the same record, the consumer writes to the same S3 key.

## AWS Glue and Athena

The downstream analytics resources are configured in AWS, not created by the notebooks.

1. Create or select an AWS Glue database.
2. Create an AWS Glue Crawler with the S3 `stock-market/` prefix as its data source.
3. Configure the crawler's IAM role and target database.
4. Run the crawler to discover the JSON schema and create/update catalog tables.
5. Open Amazon Athena and select the Glue database/table.
6. Query the cataloged data using SQL.

Example query (adjust the table and column names to the schema discovered by Glue):

```sql
SELECT *
FROM your_glue_database.your_glue_table
LIMIT 10;
```

## Modernization and code improvements

The modernized notebooks retain the original tutorial's core producer → Kafka → consumer → S3 flow while improving configuration, delivery handling, and maintainability.

| Original implementation | Modernized implementation |
|---|---|
| Broker address is an empty `:9092` placeholder | Configurable `KAFKA_BOOTSTRAP_SERVERS` |
| Producer runs indefinitely without shutdown handling | Keyboard interrupt handling, flush, and close |
| Producer sends without checking broker acknowledgement | Waits for the send result and logs topic/partition/offset |
| No explicit producer delivery configuration | Idempotence and `acks="all"` are explicit |
| Consumer group and commit behavior left implicit | Explicit group ID and manual offset commits |
| `s3fs` filesystem abstraction | Boto3 `put_object` call |
| Sequential S3 object names | Deterministic topic/partition/offset keys |
| No clear relationship between S3 persistence and Kafka acknowledgement | Commit after successful S3 write |

### Delivery guarantees

The producer's idempotence protects against duplicates caused by internal producer retries within a producer session. It does not make the entire pipeline exactly-once.

The consumer follows an at-least-once approach: it writes to S3 before committing the Kafka offset. A crash after the S3 write but before the offset commit can cause a replay. Because the object key is deterministic for a Kafka record, a replay overwrites the same object key.

This simple approach is suitable for demonstrating the pattern. Production systems should additionally consider consumer rebalances, retries with backoff, dead-letter handling, batching, monitoring, schema evolution, and durable sink design.

## Limitations and future enhancements

- The producer replays records from a static CSV file; it is not connected to a live stock-market feed.
- The consumer writes one S3 object per Kafka event. High-volume pipelines should batch events to reduce the small-file problem.
- Add schema validation and a dead-letter path for malformed messages.
- Add metrics and monitoring for producer throughput, consumer lag, Kafka health, and S3 failures.
- Partition S3 data by event date and stock symbol where appropriate for Athena query performance.
- Consider converting raw JSON events to Parquet for analytical workloads.
- Add infrastructure as code for repeatable EC2, Kafka, S3, Glue, and IAM setup.
- Secure Kafka with private networking and suitable authentication/TLS.
- Add automated tests for serialization, producer behavior, consumer processing, and S3 writes.

## Acknowledgements

This project is based on the tutorial by **Darshil Parmar**:

[Stock Market Real-Time Data Analysis Using Kafka — End-to-End Data Engineering Project](https://youtu.be/KerNf0NANMo)

