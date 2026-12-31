package com.sqsspark.connector

import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * Configuration class for SQS connector
 */
case class SQSConfig(
    queueUrl: String,
    region: String,
    maxMessages: Int,
    waitTimeSeconds: Int,
    autoDelete: Boolean,
    accessKeyId: Option[String],
    secretAccessKey: Option[String],
    parallelism: Int,
    maxConcurrency: Int,
    maxPendingConnectionAcquires: Int
)

object SQSConfig {
  
  // Configuration keys
  val QUEUE_URL = "queueUrl"
  val REGION = "region"
  val MAX_MESSAGES = "maxMessages"
  val WAIT_TIME_SECONDS = "waitTimeSeconds"
  val AUTO_DELETE = "autoDelete"
  val ACCESS_KEY_ID = "accessKeyId"
  val SECRET_ACCESS_KEY = "secretAccessKey"
  val PARALLELISM = "parallelism"
  val MAX_CONCURRENCY = "maxConcurrency"
  val MAX_PENDING_CONNECTION_ACQUIRES = "maxPendingConnectionAcquires"
  
  // Default values
  val DEFAULT_REGION = "us-east-1"
  val DEFAULT_MAX_MESSAGES = 1000
  val DEFAULT_WAIT_TIME_SECONDS = 20
  val DEFAULT_AUTO_DELETE = false
  val DEFAULT_PARALLELISM = 25
  val DEFAULT_MAX_CONCURRENCY = 100
  val DEFAULT_MAX_PENDING_CONNECTION_ACQUIRES = 5000
  
  /**
   * Create SQSConfig from Spark options
   */
  def fromOptions(options: CaseInsensitiveStringMap): SQSConfig = {
    // Required parameter
    val queueUrl = Option(options.get(QUEUE_URL))
      .getOrElse(throw new IllegalArgumentException(s"$QUEUE_URL is required"))
    
    // Optional parameters with defaults
    val region = Option(options.get(REGION)).getOrElse(DEFAULT_REGION)
    val maxMessages = Option(options.get(MAX_MESSAGES))
      .map(_.toInt)
      .getOrElse(DEFAULT_MAX_MESSAGES)
    val waitTimeSeconds = Option(options.get(WAIT_TIME_SECONDS))
      .map(_.toInt)
      .getOrElse(DEFAULT_WAIT_TIME_SECONDS)
    val autoDelete = Option(options.get(AUTO_DELETE))
      .map(_.toBoolean)
      .getOrElse(DEFAULT_AUTO_DELETE)
    
    // AWS credentials (optional, will use default credential chain if not provided)
    val accessKeyId = Option(options.get(ACCESS_KEY_ID))
    val secretAccessKey = Option(options.get(SECRET_ACCESS_KEY))
    
    // Validate that both credentials are provided together
    (accessKeyId, secretAccessKey) match {
      case (Some(_), None) | (None, Some(_)) =>
        throw new IllegalArgumentException(
          "Both accessKeyId and secretAccessKey must be provided together")
      case _ => // Valid
    }
    
    val parallelism = Option(options.get(PARALLELISM))
      .map(_.toInt)
      .getOrElse(DEFAULT_PARALLELISM)
    val maxConcurrency = Option(options.get(MAX_CONCURRENCY))
      .map(_.toInt)
      .getOrElse(DEFAULT_MAX_CONCURRENCY)
    val maxPendingConnectionAcquires = Option(options.get(MAX_PENDING_CONNECTION_ACQUIRES))
      .map(_.toInt)
      .getOrElse(DEFAULT_MAX_PENDING_CONNECTION_ACQUIRES)
    
    SQSConfig(
      queueUrl = queueUrl,
      region = region,
      maxMessages = maxMessages,
      waitTimeSeconds = waitTimeSeconds,
      autoDelete = autoDelete,
      accessKeyId = accessKeyId,
      secretAccessKey = secretAccessKey,
      parallelism = parallelism,
      maxConcurrency = maxConcurrency,
      maxPendingConnectionAcquires = maxPendingConnectionAcquires
    )
  }
}
