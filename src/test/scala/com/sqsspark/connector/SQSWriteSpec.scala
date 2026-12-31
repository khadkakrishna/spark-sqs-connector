package com.sqsspark.connector

import org.apache.spark.sql.connector.write.WriterCommitMessage
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util

class SQSWriteSpec extends AnyFlatSpec with Matchers {

  private val schema: StructType = SQSSource.getSchema()

  private def makeOptions(pairs: (String, String)*): CaseInsensitiveStringMap = {
    val map = new util.HashMap[String, String]()
    pairs.foreach { case (k, v) => map.put(k, v) }
    new CaseInsensitiveStringMap(map)
  }

  private val defaultOptions: CaseInsensitiveStringMap =
    makeOptions("queueUrl" -> "https://sqs.us-east-1.amazonaws.com/123/test-queue")

  // ── SQSBatchWrite ─────────────────────────────────────────────────────────────

  "SQSBatchWrite" should "be constructed without errors" in {
    noException should be thrownBy new SQSBatchWrite(schema, defaultOptions)
  }

  it should "throw UnsupportedOperationException for toStreaming" in {
    val write = new SQSBatchWrite(schema, defaultOptions)
    an[UnsupportedOperationException] should be thrownBy write.toStreaming
  }

  it should "return a non-null BatchWrite from toBatch" in {
    val write = new SQSBatchWrite(schema, defaultOptions)
    write.toBatch should not be null
  }

  // ── SQSBatchWriteImpl ─────────────────────────────────────────────────────────

  "SQSBatchWriteImpl" should "create a DataWriterFactory without errors" in {
    val config  = SQSConfig.fromOptions(defaultOptions)
    val batchWrite = new SQSBatchWriteImpl(config, schema)
    val factory = batchWrite.createBatchWriterFactory(
      new org.apache.spark.sql.connector.write.PhysicalWriteInfo {
        override def numPartitions(): Int = 1
      }
    )
    factory should not be null
  }

  it should "commit messages by summing recordsWritten without throwing" in {
    val config     = SQSConfig.fromOptions(defaultOptions)
    val batchWrite = new SQSBatchWriteImpl(config, schema)
    val messages: Array[WriterCommitMessage] = Array(
      SQSWriterCommitMessage(5L),
      SQSWriterCommitMessage(3L)
    )
    // commit just prints a summary — no exception expected
    noException should be thrownBy batchWrite.commit(messages)
  }

  it should "abort without throwing" in {
    val config     = SQSConfig.fromOptions(defaultOptions)
    val batchWrite = new SQSBatchWriteImpl(config, schema)
    noException should be thrownBy batchWrite.abort(Array.empty)
  }

  // ── SQSDataWriterFactory ──────────────────────────────────────────────────────

  "SQSDataWriterFactory" should "be constructed without errors" in {
    val config = SQSConfig.fromOptions(defaultOptions)
    noException should be thrownBy new SQSDataWriterFactory(config, schema)
  }

  // ── SQSWriterCommitMessage ────────────────────────────────────────────────────

  "SQSWriterCommitMessage" should "hold the number of written records" in {
    SQSWriterCommitMessage(100L).recordsWritten shouldBe 100L
  }

  it should "support copy semantics as a case class" in {
    val msg  = SQSWriterCommitMessage(7L)
    val copy = msg.copy(recordsWritten = 8L)
    copy.recordsWritten shouldBe 8L
    msg.recordsWritten  shouldBe 7L   // original unchanged
  }
}

