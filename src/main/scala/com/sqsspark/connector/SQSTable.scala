package com.sqsspark.connector

import org.apache.spark.sql.connector.catalog.{SupportsRead, SupportsWrite, Table, TableCapability}
import org.apache.spark.sql.connector.read.{Batch, Scan, ScanBuilder}
import org.apache.spark.sql.connector.read.streaming.{MicroBatchStream, Offset}
import org.apache.spark.sql.connector.write.{BatchWrite, LogicalWriteInfo, Write, WriteBuilder}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import java.util

/**
 * SQS Table implementation
 */
class SQSTable(
    tableSchema: StructType,
    properties: util.Map[String, String]) extends Table with SupportsRead with SupportsWrite {
  
  private val options = new CaseInsensitiveStringMap(properties)
  
  override def name(): String = s"SQSTable(${options.get("queueUrl")})"
  
  override def schema(): StructType = tableSchema
  
  override def capabilities(): util.Set[TableCapability] = {
    util.EnumSet.of(
      TableCapability.BATCH_READ, 
      TableCapability.BATCH_WRITE,
      TableCapability.MICRO_BATCH_READ
    )
  }
  
  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
    new SQSScanBuilder(tableSchema, options)
  }
  
  override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder = {
    new SQSWriteBuilder(schema(), options)
  }
}

/**
 * Scan builder for SQS
 */
class SQSScanBuilder(
    schema: StructType,
    options: CaseInsensitiveStringMap) extends ScanBuilder {
  
  override def build(): Scan = new SQSScan(schema, options)
}

/**
 * Scan implementation for SQS
 */
class SQSScan(
    schema: StructType,
    options: CaseInsensitiveStringMap) extends Scan with Batch {
  
  override def readSchema(): StructType = schema
  
  override def toBatch: Batch = this
  
  override def toMicroBatchStream(checkpointLocation: String): MicroBatchStream = {
    new SQSMicroBatchStream(schema, options, checkpointLocation)
  }
  
  override def planInputPartitions(): Array[org.apache.spark.sql.connector.read.InputPartition] = {
    val config = SQSConfig.fromOptions(options)
    
    // Create a single partition - SQS API limit is 10 messages per request anyway
    // Users can repartition downstream if needed for parallel processing
    Array.tabulate(1) { i =>
      new SQSInputPartition(i, config)
    }
  }
  
  override def createReaderFactory(): org.apache.spark.sql.connector.read.PartitionReaderFactory = {
    new SQSPartitionReaderFactory(schema)
  }
}

/**
 * Write builder for SQS
 */
class SQSWriteBuilder(
    schema: StructType,
    options: CaseInsensitiveStringMap) extends WriteBuilder {
  
  override def build(): Write = {
    new SQSBatchWrite(schema, options)
  }
}
