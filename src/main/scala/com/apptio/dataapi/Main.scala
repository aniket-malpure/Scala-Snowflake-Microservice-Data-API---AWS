package com.apptio.dataapi

import akka.actor.typed.ActorSystem
import akka.actor.typed.scaladsl.Behaviors
import akka.http.scaladsl.Http
import com.apptio.dataapi.api.Routes
import com.apptio.dataapi.config.AppConfig
import com.apptio.dataapi.monitoring.DatadogMetrics
import com.apptio.dataapi.service.{CostService, SnowflakeService}
import org.slf4j.LoggerFactory

import scala.concurrent.ExecutionContextExecutor
import scala.util.{Failure, Success}

object Main extends App {

  private val logger = LoggerFactory.getLogger(getClass)

  // ---------------------------------------------------------------------------
  // Akka typed actor system – drives the HTTP server and async execution
  // ---------------------------------------------------------------------------
  implicit val system: ActorSystem[Nothing] =
    ActorSystem(Behaviors.empty, "snowflake-data-api")
  implicit val ec: ExecutionContextExecutor = system.executionContext

  // ---------------------------------------------------------------------------
  // Dependency wiring (manual DI – no framework needed at this scale)
  // ---------------------------------------------------------------------------
  val config    = AppConfig.load()
  val metrics   = new DatadogMetrics(config.datadog)
  val snowflake = new SnowflakeService(config.snowflake)
  val costSvc   = new CostService(snowflake, metrics)
  val routes    = new Routes(costSvc, metrics)

  // ---------------------------------------------------------------------------
  // Start the HTTP server
  // ---------------------------------------------------------------------------
  logger.info(s"Starting snowflake-data-api on ${config.server.host}:${config.server.port}")

  Http()
    .newServerAt(config.server.host, config.server.port)
    .bind(routes.allRoutes)
    .onComplete {
      case Success(binding) =>
        val addr = binding.localAddress
        logger.info(s"Server online at http://${addr.getHostString}:${addr.getPort}/")
        metrics.incrementCounter("server.start")

        sys.addShutdownHook {
          logger.info("Shutdown signal received — draining connections")
          binding.unbind()
          system.terminate()
          snowflake.close()
          metrics.close()
          logger.info("Shutdown complete")
        }

      case Failure(ex) =>
        logger.error(s"Failed to bind HTTP server: ${ex.getMessage}", ex)
        metrics.incrementCounter("server.bind_failure")
        system.terminate()
        sys.exit(1)
    }
}
