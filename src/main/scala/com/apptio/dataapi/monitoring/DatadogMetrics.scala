package com.apptio.dataapi.monitoring

import com.apptio.dataapi.config.DatadogConfig
import com.timgroup.statsd.{NonBlockingStatsDClientBuilder, StatsDClient}
import org.slf4j.LoggerFactory

/**
 * Thin wrapper around the DataDog DogStatsD client.
 * When `config.enabled = false` (e.g. in unit tests) all calls become no-ops —
 * no network traffic is generated and no exception is thrown.
 */
class DatadogMetrics(config: DatadogConfig) {

  private val logger = LoggerFactory.getLogger(getClass)

  private val client: Option[StatsDClient] =
    if (config.enabled) {
      try {
        val c = new NonBlockingStatsDClientBuilder()
          .prefix(config.prefix)
          .hostname(config.host)
          .port(config.port)
          .queueSize(10000)
          .timeout(100)
          .build()
        logger.info(s"DataDog DogStatsD connected → ${config.host}:${config.port} prefix=${config.prefix}")
        Some(c)
      } catch {
        case ex: Exception =>
          logger.warn(s"DataDog client init failed (metrics disabled): ${ex.getMessage}")
          None
      }
    } else {
      logger.info("DataDog metrics disabled (config.datadog.enabled=false)")
      None
    }

  /** Increment a counter metric by 1. Tags formatted as "key:value". */
  def incrementCounter(metric: String, tags: String*): Unit =
    client.foreach(_.incrementCounter(metric, tags: _*))

  /** Record a histogram value (e.g. latency in ms). */
  def recordHistogram(metric: String, value: Long, tags: String*): Unit =
    client.foreach(_.recordHistogramValue(metric, value, tags: _*))

  /** Record a gauge value (e.g. current queue depth, dollar amount). */
  def recordGauge(metric: String, value: Double, tags: String*): Unit =
    client.foreach(_.recordGaugeValue(metric, value, tags: _*))

  /** Record execution time for a specific operation. */
  def recordTimer(metric: String, timeMs: Long, tags: String*): Unit =
    client.foreach(_.recordExecutionTime(metric, timeMs, tags: _*))

  /** Time a block of code and emit a histogram metric. */
  def timed[A](metric: String, tags: String*)(block: => A): A = {
    val start  = System.currentTimeMillis()
    val result = block
    recordHistogram(metric, System.currentTimeMillis() - start, tags: _*)
    result
  }

  def close(): Unit = {
    client.foreach(_.stop())
    logger.info("DataDog DogStatsD client stopped")
  }
}
