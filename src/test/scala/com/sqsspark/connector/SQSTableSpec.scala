package com.sqsspark.connector

import org.apache.spark.sql.connector.catalog.TableCapability
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util

class SQSTableSpec extends AnyFlatSpec with Matchers {

  private val schema: StructType = SQSSource.getSchema()

  private def makeProperties(pairs: (String, String)*): util.Map[String, String] = {
    val map = new util.HashMap[String, String]()
    pairs.foreach { case (k, v) => map.put(k, v) }
    map
  }

  private def defaultTable: SQSTable =
    new SQSTable(
      schema,
      makeProperties("queueUrl" -> "https://sqs.us-east-1.amazonaws.com/123/test")
    )

  // ── name ─────────────────────────────────────────────────────────────────────

  "SQSTable.name" should "include the queue URL" in {
    defaultTable.name() should include("https://sqs.us-east-1.amazonaws.com/123/test")
  }

  // ── schema ───────────────────────────────────────────────────────────────────

  "SQSTable.schema" should "return the schema passed at construction" in {
    defaultTable.schema() shouldBe schema
  }

  // ── capabilities ─────────────────────────────────────────────────────────────

  "SQSTable.capabilities" should "support BATCH_READ" in {
    defaultTable.capabilities() should contain(TableCapability.BATCH_READ)
  }

  it should "support BATCH_WRITE" in {
    defaultTable.capabilities() should contain(TableCapability.BATCH_WRITE)
  }

  it should "support MICRO_BATCH_READ" in {
    defaultTable.capabilities() should contain(TableCapability.MICRO_BATCH_READ)
  }

  // ── newScanBuilder ────────────────────────────────────────────────────────────

  "SQSTable.newScanBuilder" should "return a non-null ScanBuilder" in {
    val opts = new CaseInsensitiveStringMap(
      makeProperties("queueUrl" -> "https://sqs.us-east-1.amazonaws.com/123/test")
    )
    defaultTable.newScanBuilder(opts) should not be null
  }

  // ── newWriteBuilder ───────────────────────────────────────────────────────────

  "SQSTable.newWriteBuilder" should "return a non-null WriteBuilder" in {
    val logicalWriteInfo = new org.apache.spark.sql.connector.write.LogicalWriteInfo {
      override def queryId(): String = "test-query"
      override def schema(): StructType = SQSSource.getSchema()
      override def options(): CaseInsensitiveStringMap =
        new CaseInsensitiveStringMap(
          makeProperties("queueUrl" -> "https://sqs.us-east-1.amazonaws.com/123/test")
        )
    }
    defaultTable.newWriteBuilder(logicalWriteInfo) should not be null
  }

  // ── SQSScanBuilder / SQSScan ──────────────────────────────────────────────────

  "SQSScanBuilder" should "build a Scan that returns the correct read schema" in {
    val opts = new CaseInsensitiveStringMap(
      makeProperties("queueUrl" -> "https://sqs.us-east-1.amazonaws.com/123/test")
    )
    val scan = new SQSScanBuilder(schema, opts).build()
    scan.readSchema() shouldBe schema
  }

  "SQSScan.toBatch" should "return itself" in {
    val opts = new CaseInsensitiveStringMap(
      makeProperties("queueUrl" -> "https://sqs.us-east-1.amazonaws.com/123/test")
    )
    val scan = new SQSScan(schema, opts)
    scan.toBatch shouldBe scan
  }

  // ── SQSWriteBuilder ───────────────────────────────────────────────────────────

  "SQSWriteBuilder" should "build a Write object without throwing" in {
    val opts = new CaseInsensitiveStringMap(
      makeProperties("queueUrl" -> "https://sqs.us-east-1.amazonaws.com/123/test")
    )
    noException should be thrownBy new SQSWriteBuilder(schema, opts).build()
  }
}

