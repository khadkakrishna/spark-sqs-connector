# SQS Spark Connector

A Spark connector for reading messages from AWS SQS (Simple Queue Service) queues using Scala.

## Features

- **Spark SQL Integration**: Read SQS messages as DataFrames using Spark SQL
- **Batch Processing**: Efficient batch reading with configurable partitioning
- **Structured Streaming**: Micro-batch streaming support for continuous processing
- **AWS Credential Support**: Supports default credential chain or explicit credentials
- **Configurable**: Customizable message limits, partitions, and polling behavior
- **Auto-delete**: Optional automatic message deletion after successful read
- **Schema Support**: Strongly-typed schema with message metadata

## Prerequisites

- Scala 2.12.x
- Apache Spark 3.5.x
- JDK 11 or 17 (JDK 18+ is not supported by Scala 2.12.17)
- Maven 3.8+
- AWS Account with SQS access

## Installation

### Build from Source

```bash
# Clone the repository
cd spark-sqs-connector

# Point Maven at JDK 11 (required on macOS/Homebrew, where mvn bundles a newer JDK)
export JAVA_HOME=$(/usr/libexec/java_home -v 11)
mvn -v   # "Java version" must report 11.x or 17.x

# Build the project
mvn clean compile

# Create fat JAR for deployment
mvn clean package
```

The assembled JAR will be available at `target/spark-sqs-connector_2.12-0.1.0-assembly.jar` (the plain JAR without dependencies is `target/spark-sqs-connector_2.12-0.1.0.jar`). Tests run as part of `mvn package`; use `-DskipTests` to skip them.

**Troubleshooting:** if the build stops with `Maven is running on JDK 25.0.1. Use JDK 11 or 17`, Maven picked up the wrong JDK. Run the `export JAVA_HOME=...` line above in the same terminal (or add it to `~/.mavenrc` to make it permanent) and retry.

## Usage

### Batch Reading

```scala
import org.apache.spark.sql.SparkSession

val spark = SparkSession.builder()
  .appName("SQS Reader")
  .getOrCreate()

val df = spark.read
  .format("sqs")
  .option("queueUrl", "https://sqs.us-east-1.amazonaws.com/123456789012/my-queue")
  .option("region", "us-east-1")
  .load()

df.show()
```

### Structured Streaming

```scala
import org.apache.spark.sql.streaming.Trigger

val streamDF = spark.readStream
  .format("sqs")
  .option("queueUrl", "https://sqs.us-east-1.amazonaws.com/123456789012/my-queue")
  .option("region", "us-east-1")
  .option("maxMessages", "100")
  .option("autoDelete", "true")
  .load()

val query = streamDF.writeStream
  .format("console")
  .trigger(Trigger.ProcessingTime("10 seconds"))
  .start()

query.awaitTermination()
```

### Using from Python (PySpark)

The connector is a regular Spark data source registered as `sqs`, so PySpark only needs the assembly JAR on the classpath. No Python wrapper is required.

```python
from pyspark.sql import SparkSession

spark = (SparkSession.builder
    .appName("sqs-reader")
    .config("spark.jars", "/path/to/spark-sqs-connector_2.12-0.1.0-assembly.jar")
    .getOrCreate())

df = (spark.read.format("sqs")
    .option("queueUrl", "https://sqs.us-east-1.amazonaws.com/123456789012/my-queue")
    .option("region", "us-east-1")
    .option("maxMessages", 100)
    .load())

df.show()
```

Or pass the JAR on the command line:

```bash
spark-submit --jars target/spark-sqs-connector_2.12-0.1.0-assembly.jar my_job.py
# or interactively
pyspark --jars target/spark-sqs-connector_2.12-0.1.0-assembly.jar
```

Streaming works the same way with `spark.readStream.format("sqs")`. Use PySpark 3.5.x (Scala 2.12 build); PySpark builds on Scala 2.13 cannot load this JAR. On Databricks, install the JAR as a cluster library (or from a Unity Catalog volume) and use the same `format("sqs")` code.

> Note: if credentials or the queue URL are wrong, the reader logs `Warning: Failed to receive messages: ...` on the executors and returns no rows instead of raising an error. Check the executor logs if a read comes back empty.

### Configuration Options

| Option | Required | Default | Description |
|--------|----------|---------|-------------|
| `queueUrl` | Yes | - | Full URL of the SQS queue |
| `region` | No | `us-east-1` | AWS region where the queue is located |
| `maxMessages` | No | `1000` | Maximum number of messages to read per batch |
| `waitTimeSeconds` | No | `20` | Long polling wait time (0-20 seconds) |
| `autoDelete` | No | `false` | Automatically delete messages after reading |
| `accessKeyId` | No | - | AWS access key ID (optional, uses default chain if not provided) |
| `secretAccessKey` | No | - | AWS secret access key (must be provided with accessKeyId) |

### Advanced Examples

#### With Custom Configuration

```scala
val df = spark.read
  .format("sqs")
  .option("queueUrl", "https://sqs.us-east-1.amazonaws.com/123456789012/my-queue")
  .option("region", "us-east-1")
  .option("maxMessages", "500")
  .option("waitTimeSeconds", "10")
  .option("autoDelete", "false")
  .load()

// Repartition downstream if you need more parallelism for processing
val repartitioned = df.repartition(8)
```

#### With Explicit Credentials

```scala
val df = spark.read
  .format("sqs")
  .option("queueUrl", "https://sqs.us-east-1.amazonaws.com/123456789012/my-queue")
  .option("region", "us-east-1")
  .option("accessKeyId", "YOUR_ACCESS_KEY")
  .option("secretAccessKey", "YOUR_SECRET_KEY")
  .load()
```

#### Processing and Filtering

```scala
import org.apache.spark.sql.functions._

// Filter messages
val filtered = df.filter(length(col("body")) > 100)

// Parse JSON body
val parsed = df.select(
  col("messageId"),
  from_json(col("body"), schema).as("data")
)

// Aggregate by time window
val aggregated = df
  .groupBy(window(from_unixtime(col("timestamp") / 1000), "1 minute"))
  .agg(count("*").as("message_count"))
```

#### Write to Another Sink

```scala
df.write
  .mode("overwrite")
  .parquet("/path/to/output")
```

## Schema

Each message is represented with the following schema:

```
root
 |-- messageId: string (nullable = false)
 |-- body: string (nullable = false)
 |-- receiptHandle: string (nullable = false)
 |-- attributes: map (nullable = true)
 |    |-- key: string
 |    |-- value: string
 |-- timestamp: long (nullable = false)
```

- **messageId**: Unique identifier for the message
- **body**: The message body content
- **receiptHandle**: Handle for deleting the message (if needed)
- **attributes**: Message attributes and metadata
- **timestamp**: Unix timestamp (milliseconds) when the message was received

## Running Examples

### Build and Run

```bash
mvn clean package            # compile, run tests, build JARs
./run.sh <main.class> [args] # runs the assembly JAR via spark-submit
```

### Submit to Spark Cluster

```bash
spark-submit \
  --class com.sqsspark.examples.QuickStart \
  --master yarn \
  --deploy-mode cluster \
  target/spark-sqs-connector_2.12-0.1.0-assembly.jar \
  https://sqs.us-east-1.amazonaws.com/123456789012/my-queue \
  us-east-1
```

## AWS Credentials

The connector supports multiple ways to provide AWS credentials:

1. **Default Credential Chain** (Recommended):
   - Environment variables (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`)
   - AWS credentials file (`~/.aws/credentials`)
   - IAM instance profile (for EC2/EMR)

2. **Explicit Credentials**:
   - Provide `accessKeyId` and `secretAccessKey` options
   - Not recommended for production use

## Best Practices

### Batch Processing
1. **Use Long Polling**: Set `waitTimeSeconds` to reduce empty responses and costs
2. **Repartition for Parallelism**: Use `.repartition()` on the DataFrame for parallel processing
3. **Auto-delete Carefully**: Only enable `autoDelete` after ensuring processing succeeds

### Streaming Processing
1. **Enable Auto-delete**: Set `autoDelete=true` to prevent reprocessing (required for streaming)
2. **Configure Triggers**: Use appropriate trigger intervals based on your use case
3. **Monitor Queue Depth**: Watch for queue buildup if processing can't keep up
4. **Handle Backpressure**: Adjust `maxMessages` to control batch sizes

**Note**: Streaming mode requires `autoDelete=true` because SQS does not natively support offset tracking like Kafka. Messages are deleted after successful processing to prevent reprocessing. Checkpoint location is optional and only tracks batch metadata - the actual deduplication happens via message deletion.

### General
1. **IAM Permissions**: Ensure the Spark application has necessary SQS permissions:
   - `sqs:ReceiveMessage`
   - `sqs:DeleteMessage` (if using autoDelete)
   - `sqs:GetQueueAttributes` (required for streaming)
2. **Monitor**: Track message processing and handle failures appropriately

## IAM Policy Example

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "sqs:ReceiveMessage",
        "sqs:DeleteMessage",
        "sqs:GetQueueAttributes"
      ],
      "Resource": "arn:aws:sqs:us-east-1:123456789012:my-queue"
    }
  ]
}
```

## Limitations

- **Message Visibility**: Messages remain visible during processing unless autoDelete is enabled
- **SQS Limits**: Subject to SQS service limits (max 10 messages per request)
- **No Write Support**: This connector only supports reading from SQS, not writing
- **At-least-once Delivery**: In streaming mode, messages may be reprocessed if failures occur before deletion

## Troubleshooting

### No messages returned
- Verify the queue URL is correct
- Check AWS credentials and IAM permissions
- Ensure messages exist in the queue
- Increase `waitTimeSeconds` for long polling

### Authentication errors
- Verify AWS credentials are configured correctly
- Check IAM permissions
- Ensure the region matches the queue location

### Performance issues
- Use `.repartition()` on the DataFrame for parallel downstream processing
- Adjust `maxMessages` based on your use case
- Use `waitTimeSeconds` for efficient polling
- Note: SQS has a hard limit of 10 messages per API call

## License

This project is licensed under the MIT License.

## Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

## Support

For issues and questions, please open an issue on GitHub.
