package com.apptio.dataapi.models

import io.circe.{Decoder, Encoder}
import io.circe.generic.semiauto._

// ---------------------------------------------------------------------------
// Core domain: a single enterprise cost record sourced from Snowflake
// ---------------------------------------------------------------------------
final case class CostRecord(
  recordId:      String,
  tenantId:      String,
  costCenter:    String,
  service:       String,
  region:        String,
  amount:        Double,
  currency:      String,
  billingPeriod: String,
  category:      String,
  tags:          Map[String, String]
)

object CostRecord {
  implicit val encoder: Encoder[CostRecord] = deriveEncoder[CostRecord]
  implicit val decoder: Decoder[CostRecord] = deriveDecoder[CostRecord]
}

// ---------------------------------------------------------------------------
// Query parameters passed to the REST layer
// ---------------------------------------------------------------------------
final case class CostQuery(
  tenantId:      String,
  billingPeriod: Option[String] = None,
  costCenter:    Option[String] = None,
  service:       Option[String] = None,
  limit:         Int            = 1000,
  offset:        Int            = 0
) {
  require(limit > 0 && limit <= 10000, "limit must be between 1 and 10000")
  require(offset >= 0,                  "offset must be non-negative")
}

object CostQuery {
  implicit val decoder: Decoder[CostQuery] = deriveDecoder[CostQuery]
}

// ---------------------------------------------------------------------------
// Aggregated spend summary returned from /summary endpoint
// ---------------------------------------------------------------------------
final case class CostSummary(
  tenantId:      String,
  totalAmount:   Double,
  currency:      String,
  billingPeriod: String,
  breakdown:     Map[String, Double],   // service -> spend
  recordCount:   Long
)

object CostSummary {
  implicit val encoder: Encoder[CostSummary] = deriveEncoder[CostSummary]
}
