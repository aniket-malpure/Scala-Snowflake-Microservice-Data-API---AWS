package com.apptio.dataapi.service

import com.apptio.dataapi.models.{CostQuery, CostRecord, CostSummary}
import com.apptio.dataapi.monitoring.DatadogMetrics
import org.slf4j.LoggerFactory

import scala.concurrent.{ExecutionContext, Future}

// ---------------------------------------------------------------------------
// Trait – mockable boundary for HTTP layer tests
// ---------------------------------------------------------------------------
trait CostServiceTrait {
  def getCostRecords(query: CostQuery): Future[Seq[CostRecord]]
  def getCostSummary(tenantId: String, billingPeriod: String): Future[CostSummary]
  def ingestCostRecords(records: Seq[CostRecord]): Future[Int]
}

// ---------------------------------------------------------------------------
// Production implementation: validation → Snowflake → DataDog metrics
// ---------------------------------------------------------------------------
class CostService(snowflake: SnowflakeServiceTrait, metrics: DatadogMetrics)
                 (implicit ec: ExecutionContext) extends CostServiceTrait {

  private val logger = LoggerFactory.getLogger(getClass)

  // -------------------------------------------------------------------------
  // Query cost records with timing and per-tenant tags
  // -------------------------------------------------------------------------
  override def getCostRecords(query: CostQuery): Future[Seq[CostRecord]] = {
    val start  = System.currentTimeMillis()
    val tenant = s"tenant:${query.tenantId}"

    snowflake
      .queryCostRecords(
        query.tenantId, query.billingPeriod, query.costCenter,
        query.service, query.limit, query.offset
      )
      .map { records =>
        val latency = System.currentTimeMillis() - start
        metrics.recordHistogram("cost.query.latency_ms", latency, tenant)
        metrics.incrementCounter("cost.query.success", tenant)
        metrics.recordGauge("cost.query.result_size", records.size.toDouble, tenant)
        logger.info(s"queryCostRecords tenant=${query.tenantId} returned=${records.size} latency=${latency}ms")
        records
      }
      .recover { case ex =>
        metrics.incrementCounter("cost.query.error", tenant)
        logger.error(s"getCostRecords failed tenant=${query.tenantId}: ${ex.getMessage}", ex)
        throw ex
      }
  }

  // -------------------------------------------------------------------------
  // Aggregated spend summary
  // -------------------------------------------------------------------------
  override def getCostSummary(tenantId: String, billingPeriod: String): Future[CostSummary] = {
    val start  = System.currentTimeMillis()
    val tenant = s"tenant:$tenantId"

    snowflake.getCostSummary(tenantId, billingPeriod)
      .map { summary =>
        val latency = System.currentTimeMillis() - start
        metrics.recordHistogram("cost.summary.latency_ms", latency, tenant)
        metrics.recordGauge("cost.summary.total_amount", summary.totalAmount, tenant)
        logger.info(s"getCostSummary tenant=$tenantId total=${summary.totalAmount} records=${summary.recordCount}")
        summary
      }
      .recover { case ex =>
        metrics.incrementCounter("cost.summary.error", tenant)
        logger.error(s"getCostSummary failed tenant=$tenantId: ${ex.getMessage}", ex)
        throw ex
      }
  }

  // -------------------------------------------------------------------------
  // Ingest with validation: filter negatives, blanks, then batch-insert
  // -------------------------------------------------------------------------
  override def ingestCostRecords(records: Seq[CostRecord]): Future[Int] = {
    val start = System.currentTimeMillis()

    val (valid, invalid) = records.partition(r => r.tenantId.nonEmpty && r.amount >= 0 && r.recordId.nonEmpty)
    if (invalid.nonEmpty)
      logger.warn(s"ingestCostRecords: dropping ${invalid.size} invalid records (blank tenantId / negative amount / blank recordId)")

    if (valid.isEmpty) return Future.successful(0)

    snowflake.insertCostRecords(valid)
      .map { inserted =>
        val latency = System.currentTimeMillis() - start
        metrics.recordHistogram("cost.ingest.latency_ms", latency)
        metrics.recordGauge("cost.ingest.records_inserted", inserted.toDouble)
        metrics.incrementCounter("cost.ingest.success")
        logger.info(s"ingestCostRecords inserted=$inserted latency=${latency}ms")
        inserted
      }
      .recover { case ex =>
        metrics.incrementCounter("cost.ingest.error")
        logger.error(s"ingestCostRecords failed: ${ex.getMessage}", ex)
        throw ex
      }
  }
}
