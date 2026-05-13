package com.apptio.dataapi.service

import com.apptio.dataapi.config.DatadogConfig
import com.apptio.dataapi.models.{CostQuery, CostRecord, CostSummary}
import com.apptio.dataapi.monitoring.DatadogMetrics
import org.mockito.ArgumentMatchersSugar
import org.mockito.MockitoSugar
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.Future

class CostServiceSpec
    extends AnyFlatSpec
    with Matchers
    with MockitoSugar
    with ArgumentMatchersSugar
    with ScalaFutures {

  implicit val patience: PatienceConfig =
    PatienceConfig(Span(5, Seconds), Span(100, Millis))

  // Disabled DataDog → pure no-op, no network calls during tests
  private val noopMetrics =
    new DatadogMetrics(DatadogConfig("localhost", 8125, "test", enabled = false))

  private val mockSnowflake = mock[SnowflakeServiceTrait]

  private def newService = new CostService(mockSnowflake, noopMetrics)

  // -------------------------------------------------------------------------
  // Sample fixtures
  // -------------------------------------------------------------------------
  private def record(id: String, tenant: String = "tenant-a", amount: Double = 100.0) =
    CostRecord(id, tenant, "eng", "EC2", "us-east-1", amount, "USD", "2024-01", "compute", Map.empty)

  private def summary(tenant: String = "tenant-a") =
    CostSummary(tenant, 5000.0, "USD", "2024-01", Map("EC2" -> 3000.0, "S3" -> 2000.0), 150L)

  // -------------------------------------------------------------------------
  // getCostRecords
  // -------------------------------------------------------------------------
  "CostService.getCostRecords" should "return records for a valid query" in {
    val svc   = newService
    val query = CostQuery("tenant-a", Some("2024-01"))
    when(mockSnowflake.queryCostRecords("tenant-a", Some("2024-01"), None, None, 1000, 0))
      .thenReturn(Future.successful(Seq(record("rec-001"))))

    val result = svc.getCostRecords(query).futureValue
    result should have size 1
    result.head.recordId shouldBe "rec-001"
    result.head.amount shouldBe 100.0
  }

  it should "return an empty sequence when no matching records exist" in {
    val svc = newService
    when(mockSnowflake.queryCostRecords("tenant-b", None, None, None, 1000, 0))
      .thenReturn(Future.successful(Seq.empty))

    svc.getCostRecords(CostQuery("tenant-b")).futureValue shouldBe empty
  }

  it should "propagate Snowflake exceptions to the caller" in {
    val svc = newService
    when(mockSnowflake.queryCostRecords(eqTo("tenant-err"), *, *, *, *, *))
      .thenReturn(Future.failed(new RuntimeException("Snowflake timeout")))

    val ex = svc.getCostRecords(CostQuery("tenant-err")).failed.futureValue
    ex.getMessage should include("Snowflake timeout")
  }

  it should "respect pagination parameters" in {
    val svc   = newService
    val query = CostQuery("tenant-a", limit = 50, offset = 100)
    when(mockSnowflake.queryCostRecords("tenant-a", None, None, None, 50, 100))
      .thenReturn(Future.successful(Seq(record("rec-005"))))

    svc.getCostRecords(query).futureValue should have size 1
    verify(mockSnowflake).queryCostRecords("tenant-a", None, None, None, 50, 100)
  }

  // -------------------------------------------------------------------------
  // getCostSummary
  // -------------------------------------------------------------------------
  "CostService.getCostSummary" should "return correct aggregated summary" in {
    val svc = newService
    when(mockSnowflake.getCostSummary("tenant-a", "2024-01"))
      .thenReturn(Future.successful(summary()))

    val result = svc.getCostSummary("tenant-a", "2024-01").futureValue
    result.totalAmount    shouldBe 5000.0
    result.recordCount    shouldBe 150L
    result.breakdown.keys should contain allOf("EC2", "S3")
  }

  it should "forward Snowflake failures" in {
    val svc = newService
    when(mockSnowflake.getCostSummary("bad-tenant", "2024-01"))
      .thenReturn(Future.failed(new RuntimeException("Query timeout")))

    svc.getCostSummary("bad-tenant", "2024-01").failed.futureValue
      .getMessage should include("Query timeout")
  }

  // -------------------------------------------------------------------------
  // ingestCostRecords
  // -------------------------------------------------------------------------
  "CostService.ingestCostRecords" should "insert all valid records" in {
    val svc     = newService
    val records = Seq(record("r1"), record("r2"), record("r3"))
    when(mockSnowflake.insertCostRecords(records)).thenReturn(Future.successful(3))

    svc.ingestCostRecords(records).futureValue shouldBe 3
  }

  it should "filter out records with blank tenantId before inserting" in {
    val svc     = newService
    val valid   = record("r1")
    val invalid = valid.copy(tenantId = "")
    when(mockSnowflake.insertCostRecords(Seq(valid))).thenReturn(Future.successful(1))

    svc.ingestCostRecords(Seq(valid, invalid)).futureValue shouldBe 1
    verify(mockSnowflake).insertCostRecords(Seq(valid)) // invalid must not reach Snowflake
  }

  it should "filter out records with negative amounts" in {
    val svc     = newService
    val valid   = record("r1", amount = 0.0)    // zero is allowed
    val invalid = record("r2", amount = -5.0)
    when(mockSnowflake.insertCostRecords(Seq(valid))).thenReturn(Future.successful(1))

    svc.ingestCostRecords(Seq(valid, invalid)).futureValue shouldBe 1
  }

  it should "return 0 immediately when all records are invalid" in {
    val svc     = newService
    val records = Seq(record("", amount = -1.0), record("r2", tenant = "", amount = -99.0))

    svc.ingestCostRecords(records).futureValue shouldBe 0
    verify(mockSnowflake, never).insertCostRecords(any[Seq[CostRecord]])
  }

  it should "return 0 and skip Snowflake when input list is empty" in {
    val svc = newService
    svc.ingestCostRecords(Seq.empty).futureValue shouldBe 0
    verify(mockSnowflake, never).insertCostRecords(any[Seq[CostRecord]])
  }
}
