package com.sqsspark.connector

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.read.{InputPartition, PartitionReaderFactory}
import org.apache.spark.sql.connector.read.streaming.{MicroBatchStream, Offset, ReadAllAvailable, ReadLimit, ReadMaxFiles, SupportsAdmissionControl}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import software.amazon.awssdk.auth.credentials.{AwsBasicCredentials, DefaultCredentialsProvider, StaticCredentialsProvider}
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.sqs.SqsClient
import software.amazon.awssdk.services.sqs.model.GetQueueAttributesRequest
import scala.collection.JavaConverters._

/**
 * MicroBatch stream implementation for SQS
 * Enables structured streaming with micro-batch processing
 */
class SQSMicroBatchStream(
    schema: StructType,
    options: CaseInsensitiveStringMap,
    checkpointLocation: String) extends MicroBatchStream with SupportsAdmissionControl {
  
  private val config = SQSConfig.fromOptions(options)
  private var lastBatchId: Long = -1
  private lazy val spark = SparkSession.active
  
  override def initialOffset(): Offset = {
    SQSOffset(-1, 0)
  }
  
  override def latestOffset(): Offset = {
    // Check approximate number of messages in queue
    val sqsClient = createSQSClient()
    try {
      val request = GetQueueAttributesRequest.builder()
        .queueUrl(config.queueUrl)
        .attributeNamesWithStrings("ApproximateNumberOfMessages")
        .build()
      
      val result = sqsClient.getQueueAttributes(request)
      
      // Use attributesAsStrings() to get string keys
      val attributes = result.attributesAsStrings()
      val approxMessagesStr = attributes.get("ApproximateNumberOfMessages")
      val approxMessages = if (approxMessagesStr != null) approxMessagesStr.toInt else 0
      
      // Only advance offset if there are messages
      if (approxMessages > 0) {
        lastBatchId += 1
        SQSOffset(lastBatchId, config.maxMessages)
      } else {
        // Return current offset if no messages
        SQSOffset(lastBatchId, 0)
      }
    } catch {
      case e: Exception =>
        throw new RuntimeException(s"Failed to get queue attributes: ${e.getMessage}", e)
    } finally {
      sqsClient.close()
    }
  }
  
  override def planInputPartitions(start: Offset, end: Offset): Array[InputPartition] = {
    val startOffset = start.asInstanceOf[SQSOffset]
    val endOffset = end.asInstanceOf[SQSOffset]
    
    // Only create partitions if there's a new batch
    if (endOffset.batchId > startOffset.batchId) {
      val numPartitions = calculateOptimalPartitions()
      
      Array.tabulate(numPartitions) { i =>
        new SQSStreamingInputPartition(i, config, endOffset.batchId): InputPartition
      }
    } else {
      Array.empty[InputPartition]
    }
  }
  
  /**
   * Calculate optimal number of partitions based on cluster resources
   * Formula: (number of executors × cores per executor) × partition multiplier
   */
  private def calculateOptimalPartitions(): Int = {
    val sparkConf = spark.sparkContext.getConf
    
    // Get number of executor instances
    val numExecutors = sparkConf.getOption("spark.executor.instances")
      .orElse(sparkConf.getOption("spark.dynamicAllocation.maxExecutors"))
      .map(_.toInt)
      .getOrElse(spark.sparkContext.defaultParallelism / sparkConf.getInt("spark.executor.cores", 1))
    
    // Get cores per executor
    val coresPerExecutor = sparkConf.getInt("spark.executor.cores", 1)
    
    // Optional multiplier for fine-tuning (default 1, can be set via config)
    val partitionMultiplier = sparkConf.getInt("spark.sqs.partition.multiplier", 1)
    
    val calculatedPartitions = numExecutors * coresPerExecutor * partitionMultiplier
    
    // Ensure at least 1 partition, cap at reasonable maximum
    Math.max(1, Math.min(calculatedPartitions, 1000))
  }
  
  override def createReaderFactory(): PartitionReaderFactory = {
    new SQSPartitionReaderFactory(schema)
  }
  
  override def commit(end: Offset): Unit = {
    // Messages are deleted via autoDelete, no additional action needed
  }
  
  override def stop(): Unit = {
    // Cleanup if needed
  }
  
  override def deserializeOffset(json: String): Offset = {
    SQSOffset.fromJson(json)
  }
  
  override def latestOffset(startOffset: Offset, limit: ReadLimit): Offset = {
    limit match {
      case _: ReadAllAvailable =>
        latestOffset()
      case maxFiles: ReadMaxFiles =>
        // Limit the number of messages per batch
        val current = latestOffset().asInstanceOf[SQSOffset]
        val limitedBatchId = Math.min(current.batchId, startOffset.asInstanceOf[SQSOffset].batchId + maxFiles.maxFiles())
        SQSOffset(limitedBatchId, current.maxMessagesInBatch)
      case _ =>
        latestOffset()
    }
  }
  
  private def createSQSClient(): SqsClient = {
    val credentialsProvider = config.accessKeyId.zip(config.secretAccessKey).headOption match {
      case Some((accessKey, secretKey)) =>
        val credentials = AwsBasicCredentials.create(accessKey, secretKey)
        StaticCredentialsProvider.create(credentials)
      case None =>
        DefaultCredentialsProvider.create()
    }
    
    SqsClient.builder()
      .region(Region.of(config.region))
      .credentialsProvider(credentialsProvider)
      .build()
  }
}

/**
 * Offset implementation for SQS streaming
 * @param batchId Sequential batch identifier
 * @param maxMessagesInBatch Maximum messages to read in this batch
 */
case class SQSOffset(batchId: Long, maxMessagesInBatch: Int = 0) extends Offset {
  override def json(): String = s"""{{"batchId": $batchId, "maxMessagesInBatch": $maxMessagesInBatch}}"""
}

object SQSOffset {
  def fromJson(json: String): SQSOffset = {
    // Simple JSON parsing
    val batchIdPattern = """"batchId"\s*:\s*(\d+)""".r
    val maxMessagesPattern = """"maxMessagesInBatch"\s*:\s*(\d+)""".r
    
    val batchId = batchIdPattern.findFirstMatchIn(json)
      .map(_.group(1).toLong)
      .getOrElse(0L)
    
    val maxMessages = maxMessagesPattern.findFirstMatchIn(json)
      .map(_.group(1).toInt)
      .getOrElse(0)
    
    SQSOffset(batchId, maxMessages)
  }
}

/**
 * Streaming input partition for SQS
 */
class SQSStreamingInputPartition(
    partitionId: Int,
    config: SQSConfig,
    batchId: Long) extends InputPartition {
  
  def getPartitionId: Int = partitionId
  def getConfig: SQSConfig = config
  def getBatchId: Long = batchId
}
