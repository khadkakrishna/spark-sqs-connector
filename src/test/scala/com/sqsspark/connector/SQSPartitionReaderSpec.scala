package com.sqsspark.connector

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.read.InputPartition
import org.apache.spark.sql.types._
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class SQSPartitionReaderSpec extends AnyFlatSpec with Matchers {

  private val schema: StructType = SQSSource.getSchema()

  private def makeConfig(extra: Map[String, String] = Map.empty): SQSConfig = {
    SQSConfig(
      queueUrl                    = extra.getOrElse("queueUrl", "https://sqs.us-east-1.amazonaws.com/123/test"),
      region                      = extra.getOrElse("region", "us-east-1"),
      maxMessages                 = extra.getOrElse("maxMessages", "1000").toInt,
      waitTimeSeconds             = extra.getOrElse("waitTimeSeconds", "20").toInt,
      autoDelete                  = extra.getOrElse("autoDelete", "false").toBoolean,
      accessKeyId                 = extra.get("accessKeyId"),
      secretAccessKey             = extra.get("secretAccessKey"),
      parallelism                 = extra.getOrElse("parallelism", "25").toInt,
      maxConcurrency              = extra.getOrElse("maxConcurrency", "100").toInt,
      maxPendingConnectionAcquires = extra.getOrElse("maxPendingConnectionAcquires", "5000").toInt
    )
  }

  // ── SQSInputPartition ─────────────────────────────────────────────────────────

  "SQSInputPartition" should "expose partitionId and config" in {
    val config    = makeConfig()
    val partition = new SQSInputPartition(3, config)
    partition.partitionId shouldBe 3
    partition.config      shouldBe config
  }

  // ── SQSStreamingInputPartition ────────────────────────────────────────────────

  "SQSStreamingInputPartition" should "expose partitionId, config, and batchId" in {
    val config    = makeConfig()
    val partition = new SQSStreamingInputPartition(2, config, 99L)
    partition.getPartitionId shouldBe 2
    partition.getConfig      shouldBe config
    partition.getBatchId     shouldBe 99L
  }

  // ── SQSPartitionReaderFactory ─────────────────────────────────────────────────

  "SQSPartitionReaderFactory" should "throw for unsupported partition types" in {
    val factory = new SQSPartitionReaderFactory(schema)
    val unknownPartition = new InputPartition {}
    an[IllegalArgumentException] should be thrownBy factory.createReader(unknownPartition)
  }

  // ── SQSDataWriterFactory / SQSBatchWrite ─────────────────────────────────────

  "SQSDataWriterFactory" should "be created without errors" in {
    val config  = makeConfig()
    noException should be thrownBy new SQSDataWriterFactory(config, schema)
  }

  // ── SQSWriterCommitMessage ────────────────────────────────────────────────────

  "SQSWriterCommitMessage" should "store the records written count" in {
    val msg = SQSWriterCommitMessage(42L)
    msg.recordsWritten shouldBe 42L
  }

  it should "support equality" in {
    SQSWriterCommitMessage(10L) shouldBe SQSWriterCommitMessage(10L)
    SQSWriterCommitMessage(10L) should not be SQSWriterCommitMessage(11L)
  }
}

