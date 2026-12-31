package com.sqsspark.connector

import org.apache.spark.sql.connector.write.{BatchWrite, DataWriter, DataWriterFactory, PhysicalWriteInfo, Write, WriterCommitMessage, WriteBuilder, V1Write}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.sql.sources.{InsertableRelation}
import org.apache.spark.sql.{DataFrame, SQLContext, SaveMode}
import software.amazon.awssdk.auth.credentials.{AwsBasicCredentials, DefaultCredentialsProvider, StaticCredentialsProvider}
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.sqs.SqsClient
import software.amazon.awssdk.services.sqs.model.{SendMessageBatchRequest, SendMessageBatchRequestEntry}
import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

/**
 * Batch write implementation for SQS
 */
class SQSBatchWrite(
    schema: StructType,
    options: CaseInsensitiveStringMap) extends Write {
  
  private val config = SQSConfig.fromOptions(options)
  
  override def toBatch: BatchWrite = {
    new SQSBatchWriteImpl(config, schema)
  }
  
  // Support V1 Write for better compatibility
  override def toStreaming: org.apache.spark.sql.connector.write.streaming.StreamingWrite = {
    throw new UnsupportedOperationException("Streaming write is not supported for SQS")
  }
}

/**
 * Actual batch write implementation
 */
class SQSBatchWriteImpl(
    config: SQSConfig,
    schema: StructType) extends BatchWrite {
  
  override def createBatchWriterFactory(info: PhysicalWriteInfo): DataWriterFactory = {
    new SQSDataWriterFactory(config, schema)
  }
  
  override def commit(messages: Array[WriterCommitMessage]): Unit = {
    // Aggregate results from all partitions
    val totalMessages = messages.map(_.asInstanceOf[SQSWriterCommitMessage].recordsWritten).sum
    println(s"Successfully wrote $totalMessages messages to SQS queue: ${config.queueUrl}")
  }
  
  override def abort(messages: Array[WriterCommitMessage]): Unit = {
    println(s"Write operation aborted for queue: ${config.queueUrl}")
  }
}

/**
 * Factory for creating data writers per partition
 */
class SQSDataWriterFactory(
    config: SQSConfig,
    schema: StructType) extends DataWriterFactory {
  
  override def createWriter(partitionId: Int, taskId: Long): DataWriter[InternalRow] = {
    new SQSDataWriter(partitionId, taskId, config, schema)
  }
}

/**
 * Data writer that writes rows to SQS
 * Batches messages for efficiency (max 10 per batch as per SQS limit)
 */
class SQSDataWriter(
    partitionId: Int,
    taskId: Long,
    config: SQSConfig,
    schema: StructType) extends DataWriter[InternalRow] {
  
  private val sqsClient: SqsClient = createSQSClient()
  private val messageBatch = ArrayBuffer[SendMessageBatchRequestEntry]()
  private var recordsWritten = 0L
  private val BATCH_SIZE = 10 // SQS maximum batch size
  
  private def createSQSClient(): SqsClient = {
    val builder = SqsClient.builder()
      .region(Region.of(config.region))
    
    config.accessKeyId.zip(config.secretAccessKey).headOption match {
      case Some((accessKey, secretKey)) =>
        val credentials = AwsBasicCredentials.create(accessKey, secretKey)
        builder.credentialsProvider(StaticCredentialsProvider.create(credentials))
      case None =>
        builder.credentialsProvider(DefaultCredentialsProvider.builder().build())
    }
    
    builder.build()
  }
  
  override def write(record: InternalRow): Unit = {
    // Extract message body from the row
    // Assumes schema has at least one field containing the message body
    val messageBody = rowToMessageBody(record)
    
    val entry = SendMessageBatchRequestEntry.builder()
      .id(s"msg-${partitionId}-${taskId}-${recordsWritten}")
      .messageBody(messageBody)
      .build()
    
    messageBatch += entry
    
    // Send batch when it reaches SQS limit
    if (messageBatch.size >= BATCH_SIZE) {
      sendBatch()
    }
  }
  
  private def rowToMessageBody(row: InternalRow): String = {
    // If schema has a "body" field, use that; otherwise use the first string field
    val bodyIndex = schema.fieldNames.indexOf("body") match {
      case -1 => 0 // Default to first field
      case idx => idx
    }
    
    if (row.isNullAt(bodyIndex)) {
      throw new IllegalArgumentException("Message body cannot be null")
    }
    
    row.getString(bodyIndex)
  }
  
  private def sendBatch(): Unit = {
    if (messageBatch.nonEmpty) {
      try {
        val request = SendMessageBatchRequest.builder()
          .queueUrl(config.queueUrl)
          .entries(messageBatch.asJava)
          .build()
        
        val result = sqsClient.sendMessageBatch(request)
        
        // Check for failures
        if (result.hasFailed) {
          val failures = result.failed().asScala
          throw new RuntimeException(
            s"Failed to send ${failures.size} messages: ${failures.map(_.message()).mkString(", ")}"
          )
        }
        
        recordsWritten += messageBatch.size
        messageBatch.clear()
      } catch {
        case e: Exception =>
          throw new RuntimeException(s"Failed to send messages to SQS: ${e.getMessage}", e)
      }
    }
  }
  
  override def commit(): WriterCommitMessage = {
    // Send any remaining messages
    sendBatch()
    sqsClient.close()
    SQSWriterCommitMessage(recordsWritten)
  }
  
  override def abort(): Unit = {
    messageBatch.clear()
    sqsClient.close()
  }
  
  override def close(): Unit = {
    // close() is called after commit() or abort(), so client is already closed
    // This is a no-op as cleanup is done in commit/abort
  }
}

/**
 * Commit message containing write statistics
 */
case class SQSWriterCommitMessage(recordsWritten: Long) extends WriterCommitMessage
