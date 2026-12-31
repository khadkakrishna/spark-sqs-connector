package com.sqsspark.connector

import org.apache.spark.sql.types._
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class SQSSourceSpec extends AnyFlatSpec with Matchers {

  // ── getSchema ────────────────────────────────────────────────────────────────

  "SQSSource.getSchema" should "return a StructType with 5 fields" in {
    val schema = SQSSource.getSchema()
    schema.fields.length shouldBe 5
  }

  it should "contain a non-nullable StringType 'messageId' field" in {
    val field = SQSSource.getSchema()("messageId")
    field.dataType shouldBe StringType
    field.nullable shouldBe false
  }

  it should "contain a non-nullable StringType 'body' field" in {
    val field = SQSSource.getSchema()("body")
    field.dataType shouldBe StringType
    field.nullable shouldBe false
  }

  it should "contain a non-nullable StringType 'receiptHandle' field" in {
    val field = SQSSource.getSchema()("receiptHandle")
    field.dataType shouldBe StringType
    field.nullable shouldBe false
  }

  it should "contain a nullable MapType 'attributes' field with string keys and values" in {
    val field = SQSSource.getSchema()("attributes")
    field.dataType shouldBe MapType(StringType, StringType)
    field.nullable shouldBe true
  }

  it should "contain a non-nullable LongType 'timestamp' field" in {
    val field = SQSSource.getSchema()("timestamp")
    field.dataType shouldBe LongType
    field.nullable shouldBe false
  }

  // ── SQSSource class ──────────────────────────────────────────────────────────

  "SQSSource" should "register the short name 'sqs'" in {
    new SQSSource().shortName() shouldBe "sqs"
  }

  it should "report that it supports external metadata" in {
    new SQSSource().supportsExternalMetadata() shouldBe true
  }

  it should "infer the schema from options" in {
    val options = new org.apache.spark.sql.util.CaseInsensitiveStringMap(
      java.util.Collections.emptyMap[String, String]()
    )
    val schema = new SQSSource().inferSchema(options)
    schema shouldBe SQSSource.getSchema()
  }
}

