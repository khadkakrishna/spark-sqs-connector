package com.sqsspark.connector

import org.apache.spark.sql.connector.catalog.{Table, TableProvider}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.sources.DataSourceRegister
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import java.util

/**
 * SQS Data Source implementation for Spark SQL
 * Registers as "sqs" format
 */
class SQSSource extends TableProvider with DataSourceRegister {
  
  override def shortName(): String = "sqs"
  
  override def inferSchema(options: CaseInsensitiveStringMap): StructType = {
    SQSSource.getSchema()
  }
  
  override def getTable(
      schema: StructType,
      partitioning: Array[Transform],
      properties: util.Map[String, String]): Table = {
    new SQSTable(schema, properties)
  }
  
  override def supportsExternalMetadata(): Boolean = true
}

object SQSSource {
  /**
   * Schema for SQS messages
   * Each message contains:
   * - messageId: Unique identifier for the message
   * - body: Message body content
   * - receiptHandle: Handle for deleting the message
   * - attributes: Message attributes (metadata)
   * - timestamp: When the message was received
   */
  def getSchema(): StructType = StructType(Seq(
    StructField("messageId", StringType, nullable = false),
    StructField("body", StringType, nullable = false),
    StructField("receiptHandle", StringType, nullable = false),
    StructField("attributes", MapType(StringType, StringType), nullable = true),
    StructField("timestamp", LongType, nullable = false)
  ))
}
