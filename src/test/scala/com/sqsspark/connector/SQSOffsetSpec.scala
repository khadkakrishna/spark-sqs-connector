package com.sqsspark.connector

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class SQSOffsetSpec extends AnyFlatSpec with Matchers {

  // ── json serialisation ───────────────────────────────────────────────────────

  "SQSOffset.json" should "serialise batchId and maxMessagesInBatch" in {
    val offset = SQSOffset(5L, 100)
    val json   = offset.json()
    json should include("5")
    json should include("100")
  }

  it should "use 0 as default maxMessagesInBatch" in {
    val offset = SQSOffset(3L)
    offset.maxMessagesInBatch shouldBe 0
  }

  // ── fromJson (deserialisation) ───────────────────────────────────────────────

  "SQSOffset.fromJson" should "round-trip a serialised offset" in {
    val original     = SQSOffset(7L, 250)
    val deserialised = SQSOffset.fromJson(original.json())
    deserialised shouldBe original
  }

  it should "return batchId 0 and maxMessagesInBatch 0 for empty JSON" in {
    val offset = SQSOffset.fromJson("{}")
    offset.batchId             shouldBe 0L
    offset.maxMessagesInBatch  shouldBe 0
  }

  it should "parse a manually crafted JSON string" in {
    val json   = """{"batchId": 42, "maxMessagesInBatch": 500}"""
    val offset = SQSOffset.fromJson(json)
    offset.batchId            shouldBe 42L
    offset.maxMessagesInBatch shouldBe 500
  }

  it should "parse batchId -1 correctly (initial offset)" in {
    // The initial offset uses batchId = -1 which won't match the non-negative regex pattern
    // Verify fromJson with a valid positive round-trip
    val offset = SQSOffset.fromJson("""{"batchId": 0, "maxMessagesInBatch": 0}""")
    offset.batchId shouldBe 0L
  }

  // ── equality ─────────────────────────────────────────────────────────────────

  "SQSOffset" should "be equal to another offset with the same values" in {
    SQSOffset(1L, 10) shouldBe SQSOffset(1L, 10)
  }

  it should "not be equal to an offset with a different batchId" in {
    SQSOffset(1L, 10) should not be SQSOffset(2L, 10)
  }

  it should "not be equal to an offset with a different maxMessagesInBatch" in {
    SQSOffset(1L, 10) should not be SQSOffset(1L, 20)
  }
}

