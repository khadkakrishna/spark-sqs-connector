package com.sqsspark.connector

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.read.{InputPartition, PartitionReader, PartitionReaderFactory}
import org.apache.spark.sql.types.StructType
import org.apache.spark.unsafe.types.UTF8String
import software.amazon.awssdk.auth.credentials.{DefaultCredentialsProvider, AwsBasicCredentials, StaticCredentialsProvider}
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.sqs.SqsAsyncClient
import software.amazon.awssdk.services.sqs.model._
import software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClient
import java.util.concurrent.CompletableFuture
import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.concurrent.{Await, Future}
import scala.concurrent.duration._
import scala.concurrent.ExecutionContext.Implicits.global

/**
 * Input partition for SQS
 */
class SQSInputPartition(
    val partitionId: Int,
    val config: SQSConfig) extends InputPartition

/**
 * Factory for creating partition readers
 */
class SQSPartitionReaderFactory(schema: StructType) extends PartitionReaderFactory {
  override def createReader(partition: InputPartition): PartitionReader[InternalRow] = {
    partition match {
      case sqsPartition: SQSInputPartition =>
        new SQSPartitionReader(sqsPartition.config, schema)
      case streamingPartition: SQSStreamingInputPartition =>
        new SQSPartitionReader(streamingPartition.getConfig, schema)
      case _ =>
        throw new IllegalArgumentException(s"Unsupported partition type: ${partition.getClass}")
    }
  }
}

/**
 * Partition reader that reads messages from SQS with parallel async calls
 */
class SQSPartitionReader(
    config: SQSConfig,
    schema: StructType) extends PartitionReader[InternalRow] {
  
  private val sqsClient: SqsAsyncClient = createSQSAsyncClient()
  private val messageBuffer = mutable.Queue[Message]()
  private var currentRow: InternalRow = _
  private var hasMoreMessages = true
  private var totalMessagesRead = 0
  
  private def createSQSAsyncClient(): SqsAsyncClient = {
    val httpClient = NettyNioAsyncHttpClient.builder()
      .maxConcurrency(config.maxConcurrency)
      .maxPendingConnectionAcquires(config.maxPendingConnectionAcquires)
      .build()
    
    val builder = SqsAsyncClient.builder()
      .region(Region.of(config.region))
      .httpClient(httpClient)
    
    // Use credentials if provided, otherwise use credential chain
    config.accessKeyId.zip(config.secretAccessKey).headOption match {
      case Some((accessKey, secretKey)) =>
        val credentials = AwsBasicCredentials.create(accessKey, secretKey)
        builder.credentialsProvider(StaticCredentialsProvider.create(credentials))
      case None =>
        builder.credentialsProvider(DefaultCredentialsProvider.builder().build())
    }
    
    builder.build()
  }
  
  private def fetchMessages(): Unit = {
    if (hasMoreMessages && totalMessagesRead < config.maxMessages) {
      try {
        val remainingMessages = config.maxMessages - totalMessagesRead
        val batchSize = Math.min(10, remainingMessages) // SQS max per call
        
        // Calculate how many parallel calls to make
        val numCalls = Math.min(config.parallelism, Math.ceil(remainingMessages.toDouble / batchSize).toInt)
        
        // Make parallel async calls
        val futures = (1 to numCalls).map { _ =>
          val request = ReceiveMessageRequest.builder()
            .queueUrl(config.queueUrl)
            .maxNumberOfMessages(batchSize)
            .waitTimeSeconds(config.waitTimeSeconds)
            .attributeNamesWithStrings("All")
            .messageAttributeNames("All")
            .build()
          
          sqsClient.receiveMessage(request)
        }
        
        // Wait for all futures to complete
        val allMessages = futures.flatMap { future =>
          try {
            val result = future.get()  // Blocks until complete
            result.messages().asScala.toList
          } catch {
            case e: Exception =>
              println(s"Warning: Failed to receive messages: ${e.getMessage}")
              List.empty[Message]
          }
        }
        
        if (allMessages.isEmpty) {
          hasMoreMessages = false
        } else {
          messageBuffer ++= allMessages
          totalMessagesRead += allMessages.size
          
          // Delete messages if autoDelete is enabled
          if (config.autoDelete) {
            deleteMessages(allMessages)
          }
        }
      } catch {
        case e: Exception =>
          throw new RuntimeException(s"Failed to receive messages from SQS: ${e.getMessage}", e)
      }
    } else {
      hasMoreMessages = false
    }
  }
  
  private def deleteMessages(messages: Seq[Message]): Unit = {
    if (messages.nonEmpty) {
      try {
        // Split into batches of 10 (SQS limit)
        messages.grouped(10).foreach { batch =>
          val entries = batch.zipWithIndex.map { case (msg, idx) =>
            DeleteMessageBatchRequestEntry.builder()
              .id(s"msg-$idx")
              .receiptHandle(msg.receiptHandle())
              .build()
          }
          
          val deleteRequest = DeleteMessageBatchRequest.builder()
            .queueUrl(config.queueUrl)
            .entries(entries.asJava)
            .build()
          
          // Wait for delete to complete (blocking)
          try {
            val result = sqsClient.deleteMessageBatch(deleteRequest).get()
            
            // Check for failures
            if (result.hasFailed) {
              val failures = result.failed().asScala
              println(s"Warning: Failed to delete ${failures.size} messages: ${failures.map(_.message()).mkString(", ")}")
            }
          } catch {
            case e: Exception =>
              println(s"Warning: Failed to delete batch: ${e.getMessage}")
          }
        }
      } catch {
        case e: Exception =>
          println(s"Warning: Failed to delete messages: ${e.getMessage}")
      }
    }
  }
  
  override def next(): Boolean = {
    if (messageBuffer.isEmpty) {
      fetchMessages()
    }
    
    if (messageBuffer.nonEmpty) {
      val message = messageBuffer.dequeue()
      currentRow = messageToRow(message)
      true
    } else {
      false
    }
  }
  
  override def get(): InternalRow = currentRow
  
  override def close(): Unit = {
    sqsClient.close()
  }
  
  private def messageToRow(message: Message): InternalRow = {
    val messageId = UTF8String.fromString(message.messageId())
    val body = UTF8String.fromString(message.body())
    val receiptHandle = UTF8String.fromString(message.receiptHandle())
    
    // Convert attributes to Map
    val attributes = if (message.hasAttributes) {
      val attrMap = message.attributes().asScala.map { case (k, v) =>
        (UTF8String.fromString(k.toString), UTF8String.fromString(v))
      }.toMap
      org.apache.spark.sql.catalyst.util.ArrayBasedMapData(attrMap)
    } else {
      org.apache.spark.sql.catalyst.util.ArrayBasedMapData.apply(Map.empty[UTF8String, UTF8String])
    }
    
    val timestamp = System.currentTimeMillis()
    
    InternalRow(messageId, body, receiptHandle, attributes, timestamp)
  }
}
