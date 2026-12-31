package com.sqsspark.connector

import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util

class SQSConfigSpec extends AnyFlatSpec with Matchers {

  private def makeOptions(pairs: (String, String)*): CaseInsensitiveStringMap = {
    val map = new util.HashMap[String, String]()
    pairs.foreach { case (k, v) => map.put(k, v) }
    new CaseInsensitiveStringMap(map)
  }

  // ── fromOptions: required parameter ─────────────────────────────────────────

  "SQSConfig.fromOptions" should "parse a minimal config with only queueUrl" in {
    val options = makeOptions("queueUrl" -> "https://sqs.us-east-1.amazonaws.com/123/test-queue")
    val config = SQSConfig.fromOptions(options)

    config.queueUrl       shouldBe "https://sqs.us-east-1.amazonaws.com/123/test-queue"
    config.region         shouldBe SQSConfig.DEFAULT_REGION
    config.maxMessages    shouldBe SQSConfig.DEFAULT_MAX_MESSAGES
    config.waitTimeSeconds shouldBe SQSConfig.DEFAULT_WAIT_TIME_SECONDS
    config.autoDelete     shouldBe SQSConfig.DEFAULT_AUTO_DELETE
    config.accessKeyId    shouldBe None
    config.secretAccessKey shouldBe None
    config.parallelism    shouldBe SQSConfig.DEFAULT_PARALLELISM
    config.maxConcurrency shouldBe SQSConfig.DEFAULT_MAX_CONCURRENCY
    config.maxPendingConnectionAcquires shouldBe SQSConfig.DEFAULT_MAX_PENDING_CONNECTION_ACQUIRES
  }

  it should "throw when queueUrl is missing" in {
    val options = makeOptions("region" -> "us-west-2")
    an[IllegalArgumentException] should be thrownBy SQSConfig.fromOptions(options)
  }

  // ── fromOptions: optional parameters ────────────────────────────────────────

  it should "parse all optional parameters correctly" in {
    val options = makeOptions(
      "queueUrl"                    -> "https://sqs.eu-west-1.amazonaws.com/456/my-queue",
      "region"                      -> "eu-west-1",
      "maxMessages"                 -> "500",
      "waitTimeSeconds"             -> "10",
      "autoDelete"                  -> "true",
      "accessKeyId"                 -> "AKIAIOSFODNN7EXAMPLE",
      "secretAccessKey"             -> "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
      "parallelism"                 -> "50",
      "maxConcurrency"              -> "200",
      "maxPendingConnectionAcquires" -> "10000"
    )
    val config = SQSConfig.fromOptions(options)

    config.queueUrl                    shouldBe "https://sqs.eu-west-1.amazonaws.com/456/my-queue"
    config.region                      shouldBe "eu-west-1"
    config.maxMessages                 shouldBe 500
    config.waitTimeSeconds             shouldBe 10
    config.autoDelete                  shouldBe true
    config.accessKeyId                 shouldBe Some("AKIAIOSFODNN7EXAMPLE")
    config.secretAccessKey             shouldBe Some("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
    config.parallelism                 shouldBe 50
    config.maxConcurrency              shouldBe 200
    config.maxPendingConnectionAcquires shouldBe 10000
  }

  // ── Credential validation ────────────────────────────────────────────────────

  it should "throw when only accessKeyId is provided without secretAccessKey" in {
    val options = makeOptions(
      "queueUrl"    -> "https://sqs.us-east-1.amazonaws.com/123/queue",
      "accessKeyId" -> "AKID"
    )
    an[IllegalArgumentException] should be thrownBy SQSConfig.fromOptions(options)
  }

  it should "throw when only secretAccessKey is provided without accessKeyId" in {
    val options = makeOptions(
      "queueUrl"       -> "https://sqs.us-east-1.amazonaws.com/123/queue",
      "secretAccessKey" -> "SECRET"
    )
    an[IllegalArgumentException] should be thrownBy SQSConfig.fromOptions(options)
  }

  it should "accept when both accessKeyId and secretAccessKey are provided" in {
    val options = makeOptions(
      "queueUrl"       -> "https://sqs.us-east-1.amazonaws.com/123/queue",
      "accessKeyId"    -> "AKID",
      "secretAccessKey" -> "SECRET"
    )
    noException should be thrownBy SQSConfig.fromOptions(options)
  }

  it should "accept when neither accessKeyId nor secretAccessKey is provided" in {
    val options = makeOptions("queueUrl" -> "https://sqs.us-east-1.amazonaws.com/123/queue")
    noException should be thrownBy SQSConfig.fromOptions(options)
  }

  // ── Case-insensitive keys ────────────────────────────────────────────────────

  it should "treat option keys case-insensitively" in {
    val options = makeOptions(
      "QUEUEURL"   -> "https://sqs.us-east-1.amazonaws.com/123/queue",
      "REGION"     -> "ap-southeast-1",
      "MAXMESSAGES" -> "200"
    )
    val config = SQSConfig.fromOptions(options)
    config.region      shouldBe "ap-southeast-1"
    config.maxMessages shouldBe 200
  }

  // ── Default constants ────────────────────────────────────────────────────────

  "SQSConfig constants" should "have the expected default values" in {
    SQSConfig.DEFAULT_REGION                       shouldBe "us-east-1"
    SQSConfig.DEFAULT_MAX_MESSAGES                 shouldBe 1000
    SQSConfig.DEFAULT_WAIT_TIME_SECONDS            shouldBe 20
    SQSConfig.DEFAULT_AUTO_DELETE                  shouldBe false
    SQSConfig.DEFAULT_PARALLELISM                  shouldBe 25
    SQSConfig.DEFAULT_MAX_CONCURRENCY              shouldBe 100
    SQSConfig.DEFAULT_MAX_PENDING_CONNECTION_ACQUIRES shouldBe 5000
  }
}

