package com.apptio.dataapi.api

import akka.actor.typed.ActorSystem
import akka.actor.typed.scaladsl.Behaviors
import akka.http.scaladsl.model.{ContentTypes, StatusCodes}
import akka.http.scaladsl.testkit.ScalatestRouteTest
import com.apptio.dataapi.config.DatadogConfig
import com.apptio.dataapi.models.{CostQuery, CostRecord, CostSummary}
import com.apptio.dataapi.monitoring.DatadogMetrics
import com.apptio.dataapi.service.CostServiceTrait
import de.heikoseeberger.akkahttpcirce.FailFastCirceSupport._
import io.circe.syntax._
import org.mockito.ArgumentMatchersSugar
import org.mockito.MockitoSugar
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.concurrent.Future

class RoutesSpec
    extends AnyFlatSpec
    with Matchers
    with ScalatestRouteTest
    with MockitoSugar
    with ArgumentMatchersSugar
    with BeforeAndAfterAll {

  // Typed ActorSystem required by Akka HTTP 10.5+
  implicit val typedSystem: ActorSystem[Nothing] =
    ActorSystem(Behaviors.empty, "routes-test-system")

  override def afterAll(): Unit = {
    typedSystem.terminate()
    super.afterAll()
  }

  private val noopMetrics =
    new DatadogMetrics(DatadogConfig("localhost", 8125, "test", enabled = false))

  private val mockCostService = mock[CostServiceTrait]
  private val routes          = new Routes(mockCostService, noopMetrics).allRoutes

  // -------------------------------------------------------------------------
  // Fixtures
  // -------------------------------------------------------------------------
  private val sampleRecord = CostRecord(
    "rec-001", "tenant-a", "eng", "EC2", "us-east-1",
    1234.56, "USD", "2024-01", "compute", Map.empty
  )
  private val sampleSummary = CostSummary(
    "tenant-a", 5000.0, "USD", "2024-01",
    Map("EC2" -> 3000.0, "S3" -> 2000.0), 150L
  )

  // -------------------------------------------------------------------------
  // GET /health
  // -------------------------------------------------------------------------
  "GET /health" should "return 200 with healthy status" in {
    Get("/health") ~> routes ~> check {
      status      shouldBe StatusCodes.OK
      contentType shouldBe ContentTypes.`application/json`
      responseAs[String] should include("healthy")
    }
  }

  // -------------------------------------------------------------------------
  // GET /api/v1/costs/{tenantId}
  // -------------------------------------------------------------------------
  "GET /api/v1/costs/{tenantId}" should "return 200 with matching records" in {
    when(mockCostService.getCostRecords(any[CostQuery]))
      .thenReturn(Future.successful(Seq(sampleRecord)))

    Get("/api/v1/costs/tenant-a") ~> routes ~> check {
      status shouldBe StatusCodes.OK
      val body = responseAs[String]
      body should include("tenant-a")
      body should include("rec-001")
      body should include(""""success":true""")
    }
  }

  it should "return 200 with empty data array when no records found" in {
    when(mockCostService.getCostRecords(any[CostQuery]))
      .thenReturn(Future.successful(Seq.empty))

    Get("/api/v1/costs/tenant-none") ~> routes ~> check {
      status shouldBe StatusCodes.OK
      responseAs[String] should include(""""data":[]""")
    }
  }

  it should "return 500 when the service throws an exception" in {
    when(mockCostService.getCostRecords(any[CostQuery]))
      .thenReturn(Future.failed(new RuntimeException("Snowflake unavailable")))

    Get("/api/v1/costs/tenant-err") ~> routes ~> check {
      status shouldBe StatusCodes.InternalServerError
      responseAs[String] should include("Snowflake unavailable")
    }
  }

  it should "pass billingPeriod query param to the service" in {
    when(mockCostService.getCostRecords(any[CostQuery]))
      .thenReturn(Future.successful(Seq(sampleRecord)))

    Get("/api/v1/costs/tenant-a?billingPeriod=2024-01&limit=50&offset=0") ~> routes ~> check {
      status shouldBe StatusCodes.OK
    }
    // Verify the service received the correct query
    verify(mockCostService).getCostRecords(
      argThat[CostQuery](q => q.billingPeriod.contains("2024-01") && q.limit == 50)
    )
  }

  // -------------------------------------------------------------------------
  // GET /api/v1/costs/{tenantId}/summary
  // -------------------------------------------------------------------------
  "GET /api/v1/costs/{tenantId}/summary" should "return 200 with cost summary" in {
    when(mockCostService.getCostSummary("tenant-a", "2024-01"))
      .thenReturn(Future.successful(sampleSummary))

    Get("/api/v1/costs/tenant-a/summary?billingPeriod=2024-01") ~> routes ~> check {
      status shouldBe StatusCodes.OK
      val body = responseAs[String]
      body should include("5000.0")
      body should include("EC2")
    }
  }

  it should "return 500 when summary service fails" in {
    when(mockCostService.getCostSummary("tenant-a", "bad-period"))
      .thenReturn(Future.failed(new RuntimeException("Warehouse suspended")))

    Get("/api/v1/costs/tenant-a/summary?billingPeriod=bad-period") ~> routes ~> check {
      status shouldBe StatusCodes.InternalServerError
    }
  }

  // -------------------------------------------------------------------------
  // POST /api/v1/costs/ingest
  // -------------------------------------------------------------------------
  "POST /api/v1/costs/ingest" should "return 201 Created on successful ingest" in {
    when(mockCostService.ingestCostRecords(any[Seq[CostRecord]]))
      .thenReturn(Future.successful(1))

    Post(
      "/api/v1/costs/ingest",
      Seq(sampleRecord).asJson.noSpaces
    ).withEntity(ContentTypes.`application/json`, Seq(sampleRecord).asJson.noSpaces) ~>
      routes ~> check {
        status shouldBe StatusCodes.Created
        responseAs[String] should include(""""inserted":1""")
      }
  }

  it should "return 500 when ingest fails" in {
    when(mockCostService.ingestCostRecords(any[Seq[CostRecord]]))
      .thenReturn(Future.failed(new RuntimeException("Batch insert failed")))

    Post(
      "/api/v1/costs/ingest",
      Seq(sampleRecord).asJson.noSpaces
    ).withEntity(ContentTypes.`application/json`, Seq(sampleRecord).asJson.noSpaces) ~>
      routes ~> check {
        status shouldBe StatusCodes.InternalServerError
      }
  }

  // -------------------------------------------------------------------------
  // 404 for unknown routes
  // -------------------------------------------------------------------------
  "Unknown routes" should "return 404" in {
    Get("/api/v2/does-not-exist") ~> routes ~> check {
      status shouldBe StatusCodes.NotFound
    }
  }
}
