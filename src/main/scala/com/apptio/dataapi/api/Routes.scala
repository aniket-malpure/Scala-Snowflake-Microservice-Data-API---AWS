package com.apptio.dataapi.api

import akka.http.scaladsl.model.StatusCodes
import akka.http.scaladsl.server.Directives._
import akka.http.scaladsl.server.{ExceptionHandler, RejectionHandler, Route}
import com.apptio.dataapi.models._
import com.apptio.dataapi.monitoring.DatadogMetrics
import com.apptio.dataapi.service.CostServiceTrait
import de.heikoseeberger.akkahttpcirce.FailFastCirceSupport._
import io.circe.syntax._
import org.slf4j.LoggerFactory

import java.util.UUID
import scala.concurrent.ExecutionContext
import scala.util.{Failure, Success}

/**
 * Akka HTTP route definitions.
 *
 * Endpoints:
 *   GET  /health                                   – liveness probe
 *   GET  /api/v1/costs/{tenantId}                  – list cost records
 *   GET  /api/v1/costs/{tenantId}/summary           – aggregated spend summary
 *   POST /api/v1/costs/ingest                       – batch ingest cost records
 */
class Routes(costService: CostServiceTrait, metrics: DatadogMetrics)
            (implicit ec: ExecutionContext) {

  private val logger = LoggerFactory.getLogger(getClass)

  // -------------------------------------------------------------------------
  // Exception + rejection handlers
  // -------------------------------------------------------------------------
  private implicit val exceptionHandler: ExceptionHandler = ExceptionHandler {
    case ex: IllegalArgumentException =>
      extractRequest { req =>
        logger.warn(s"Bad request to ${req.uri}: ${ex.getMessage}")
        complete(StatusCodes.BadRequest, Map("error" -> ex.getMessage).asJson)
      }
    case ex: Exception =>
      extractRequest { req =>
        logger.error(s"Unhandled exception for ${req.uri}: ${ex.getMessage}", ex)
        complete(StatusCodes.InternalServerError, Map("error" -> "Internal server error").asJson)
      }
  }

  private implicit val rejectionHandler: RejectionHandler =
    RejectionHandler.newBuilder()
      .handleNotFound(complete(StatusCodes.NotFound, Map("error" -> "Not found").asJson))
      .result()

  // -------------------------------------------------------------------------
  // /health  – used by Kubernetes liveness and readiness probes
  // -------------------------------------------------------------------------
  val healthRoutes: Route =
    path("health") {
      get {
        complete(StatusCodes.OK, Map(
          "status"  -> "healthy",
          "service" -> "snowflake-data-api",
          "version" -> "1.0.0"
        ).asJson)
      }
    }

  // -------------------------------------------------------------------------
  // /api/v1/costs  – cost record CRUD
  // -------------------------------------------------------------------------
  val costRoutes: Route =
    pathPrefix("api" / "v1" / "costs") {
      handleExceptions(exceptionHandler) {
        handleRejections(rejectionHandler) {
          concat(

            // POST /api/v1/costs/ingest
            (post & path("ingest") & entity(as[Seq[CostRecord]])) { records =>
              val reqId = newRequestId
              metrics.incrementCounter("api.ingest.requests", s"size:${records.size}")
              onComplete(costService.ingestCostRecords(records)) {
                case Success(count) =>
                  val meta = ResponseMeta(reqId, count, 1, records.size)
                  complete(StatusCodes.Created, ApiResponse.success(Map("inserted" -> count), meta))
                case Failure(ex) =>
                  logger.error(s"[$reqId] Ingest failed: ${ex.getMessage}")
                  val meta = ResponseMeta(reqId, 0, 0, 0)
                  complete(StatusCodes.InternalServerError,
                    ApiResponse.failure[Map[String, Int]](ex.getMessage, meta))
              }
            },

            // GET /api/v1/costs/{tenantId}/summary?billingPeriod=2024-01
            (get & path(Segment / "summary") & parameter("billingPeriod")) { (tenantId, billingPeriod) =>
              val reqId = newRequestId
              metrics.incrementCounter("api.summary.requests", s"tenant:$tenantId")
              onComplete(costService.getCostSummary(tenantId, billingPeriod)) {
                case Success(summary) =>
                  val meta = ResponseMeta(reqId, 1, 1, 1)
                  complete(ApiResponse.success(summary, meta))
                case Failure(ex) =>
                  logger.error(s"[$reqId] Summary failed tenant=$tenantId: ${ex.getMessage}")
                  val meta = ResponseMeta(reqId, 0, 0, 0)
                  complete(StatusCodes.InternalServerError,
                    ApiResponse.failure[CostSummary](ex.getMessage, meta))
              }
            },

            // GET /api/v1/costs/{tenantId}?billingPeriod=&costCenter=&service=&limit=&offset=
            (get & path(Segment) & parameters(
              "billingPeriod".optional,
              "costCenter".optional,
              "service".optional,
              "limit".as[Int].withDefault(1000),
              "offset".as[Int].withDefault(0)
            )) { (tenantId, billingPeriod, costCenter, service, limit, offset) =>
              val reqId = newRequestId
              metrics.incrementCounter("api.query.requests", s"tenant:$tenantId")
              val query = CostQuery(tenantId, billingPeriod, costCenter, service, limit, offset)
              onComplete(costService.getCostRecords(query)) {
                case Success(records) =>
                  val meta = ResponseMeta(reqId, records.size.toLong, offset / limit + 1, limit)
                  complete(ApiResponse.success(records, meta))
                case Failure(ex) =>
                  logger.error(s"[$reqId] Query failed tenant=$tenantId: ${ex.getMessage}")
                  val meta = ResponseMeta(reqId, 0, 0, limit)
                  complete(StatusCodes.InternalServerError,
                    ApiResponse.failure[Seq[CostRecord]](ex.getMessage, meta))
              }
            }
          )
        }
      }
    }

  val allRoutes: Route = concat(healthRoutes, costRoutes)

  private def newRequestId: String = UUID.randomUUID().toString.take(8)
}
