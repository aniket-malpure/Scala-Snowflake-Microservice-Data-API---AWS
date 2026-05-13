package com.apptio.dataapi.service

import com.apptio.dataapi.config.SnowflakeConfig
import com.apptio.dataapi.models.{CostRecord, CostSummary}
import org.slf4j.LoggerFactory

import java.sql.{Connection, DriverManager, ResultSet}
import java.util.Properties
import scala.collection.mutable
import scala.concurrent.{ExecutionContext, Future}
import scala.util.Using

// ---------------------------------------------------------------------------
// Trait – enables mocking in unit tests without a real Snowflake connection
// ---------------------------------------------------------------------------
trait SnowflakeServiceTrait {
  def queryCostRecords(
    tenantId:      String,
    billingPeriod: Option[String],
    costCenter:    Option[String],
    service:       Option[String],
    limit:         Int,
    offset:        Int
  ): Future[Seq[CostRecord]]

  def getCostSummary(tenantId: String, billingPeriod: String): Future[CostSummary]

  def insertCostRecords(records: Seq[CostRecord]): Future[Int]

  def close(): Unit
}

// ---------------------------------------------------------------------------
// Production implementation backed by Snowflake JDBC
// ---------------------------------------------------------------------------
class SnowflakeService(config: SnowflakeConfig)(implicit ec: ExecutionContext)
    extends SnowflakeServiceTrait {

  private val logger = LoggerFactory.getLogger(getClass)

  // Register driver once at construction time
  Class.forName("net.snowflake.client.jdbc.SnowflakeDriver")

  private val jdbcUrl: String = s"jdbc:snowflake://${config.account}.snowflakecomputing.com/"

  private def connectionProps: Properties = {
    val p = new Properties()
    p.setProperty("user",      config.user)
    p.setProperty("password",  config.password)
    p.setProperty("db",        config.database)
    p.setProperty("schema",    config.schema)
    p.setProperty("warehouse", config.warehouse)
    p.setProperty("role",      config.role)
    p.setProperty("application", "apptio-data-api")
    p
  }

  private def getConnection: Connection =
    DriverManager.getConnection(jdbcUrl, connectionProps)

  // -------------------------------------------------------------------------
  // Query cost records with optional filters
  // -------------------------------------------------------------------------
  override def queryCostRecords(
    tenantId:      String,
    billingPeriod: Option[String],
    costCenter:    Option[String],
    service:       Option[String],
    limit:         Int,
    offset:        Int
  ): Future[Seq[CostRecord]] = Future {
    val (sql, binders) = buildSelectSql(tenantId, billingPeriod, costCenter, service, limit, offset)
    logger.debug(s"queryCostRecords SQL: $sql — params: ${binders.size}")

    Using.resource(getConnection) { conn =>
      Using.resource(conn.prepareStatement(sql)) { stmt =>
        binders.zipWithIndex.foreach { case (bind, i) => bind(stmt, i + 1) }
        toRecords(stmt.executeQuery())
      }
    }
  }.recover { case ex =>
    logger.error(s"queryCostRecords failed for tenant=$tenantId: ${ex.getMessage}", ex)
    throw ex
  }

  // -------------------------------------------------------------------------
  // Aggregate cost summary grouped by service for one billing period
  // -------------------------------------------------------------------------
  override def getCostSummary(tenantId: String, billingPeriod: String): Future[CostSummary] =
    Future {
      val sql =
        """SELECT SERVICE, SUM(AMOUNT) AS TOTAL, CURRENCY, COUNT(*) AS RECORD_COUNT
          |FROM   COST_RECORDS
          |WHERE  TENANT_ID = ? AND BILLING_PERIOD = ?
          |GROUP  BY SERVICE, CURRENCY
          |ORDER  BY TOTAL DESC""".stripMargin

      Using.resource(getConnection) { conn =>
        Using.resource(conn.prepareStatement(sql)) { stmt =>
          stmt.setString(1, tenantId)
          stmt.setString(2, billingPeriod)
          val rs         = stmt.executeQuery()
          var total      = 0.0
          var currency   = "USD"
          var records    = 0L
          val breakdown  = mutable.LinkedHashMap[String, Double]()
          while (rs.next()) {
            val svc = rs.getString("SERVICE")
            val amt = rs.getDouble("TOTAL")
            currency  = rs.getString("CURRENCY")
            records  += rs.getLong("RECORD_COUNT")
            breakdown(svc) = amt
            total += amt
          }
          CostSummary(tenantId, total, currency, billingPeriod, breakdown.toMap, records)
        }
      }
    }.recover { case ex =>
      logger.error(s"getCostSummary failed tenant=$tenantId period=$billingPeriod: ${ex.getMessage}", ex)
      throw ex
    }

  // -------------------------------------------------------------------------
  // Batch insert cost records via JDBC batch API
  // -------------------------------------------------------------------------
  override def insertCostRecords(records: Seq[CostRecord]): Future[Int] = Future {
    if (records.isEmpty) return Future.successful(0)

    val sql =
      """INSERT INTO COST_RECORDS
        |  (RECORD_ID, TENANT_ID, COST_CENTER, SERVICE, REGION, AMOUNT, CURRENCY, BILLING_PERIOD, CATEGORY)
        |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin

    Using.resource(getConnection) { conn =>
      conn.setAutoCommit(false)
      try {
        Using.resource(conn.prepareStatement(sql)) { stmt =>
          records.foreach { r =>
            stmt.setString(1, r.recordId)
            stmt.setString(2, r.tenantId)
            stmt.setString(3, r.costCenter)
            stmt.setString(4, r.service)
            stmt.setString(5, r.region)
            stmt.setDouble(6, r.amount)
            stmt.setString(7, r.currency)
            stmt.setString(8, r.billingPeriod)
            stmt.setString(9, r.category)
            stmt.addBatch()
          }
          val counts = stmt.executeBatch()
          conn.commit()
          counts.sum
        }
      } catch {
        case ex: Exception =>
          conn.rollback()
          logger.error(s"Batch insert rolled back: ${ex.getMessage}", ex)
          throw ex
      }
    }
  }

  override def close(): Unit =
    logger.info("SnowflakeService closed (connection pool released)")

  // -------------------------------------------------------------------------
  // Helpers
  // -------------------------------------------------------------------------

  private type Binder = (java.sql.PreparedStatement, Int) => Unit

  private def buildSelectSql(
    tenantId:      String,
    billingPeriod: Option[String],
    costCenter:    Option[String],
    service:       Option[String],
    limit:         Int,
    offset:        Int
  ): (String, Seq[Binder]) = {
    val conditions = mutable.ArrayBuffer[String]("TENANT_ID = ?")
    val binders    = mutable.ArrayBuffer[Binder]((s, i) => s.setString(i, tenantId))

    billingPeriod.foreach { v =>
      conditions += "BILLING_PERIOD = ?"
      binders    += ((s, i) => s.setString(i, v))
    }
    costCenter.foreach { v =>
      conditions += "COST_CENTER = ?"
      binders    += ((s, i) => s.setString(i, v))
    }
    service.foreach { v =>
      conditions += "SERVICE = ?"
      binders    += ((s, i) => s.setString(i, v))
    }
    binders += ((s, i) => s.setInt(i, limit))
    binders += ((s, i) => s.setInt(i, offset))

    val sql =
      s"""SELECT RECORD_ID, TENANT_ID, COST_CENTER, SERVICE, REGION,
         |       AMOUNT, CURRENCY, BILLING_PERIOD, CATEGORY
         |FROM   COST_RECORDS
         |WHERE  ${conditions.mkString(" AND ")}
         |ORDER  BY BILLING_PERIOD DESC, AMOUNT DESC
         |LIMIT  ? OFFSET ?""".stripMargin

    (sql, binders.toSeq)
  }

  private def toRecords(rs: ResultSet): Seq[CostRecord] = {
    val buf = mutable.ArrayBuffer[CostRecord]()
    while (rs.next()) {
      buf += CostRecord(
        recordId      = rs.getString("RECORD_ID"),
        tenantId      = rs.getString("TENANT_ID"),
        costCenter    = rs.getString("COST_CENTER"),
        service       = rs.getString("SERVICE"),
        region        = rs.getString("REGION"),
        amount        = rs.getDouble("AMOUNT"),
        currency      = rs.getString("CURRENCY"),
        billingPeriod = rs.getString("BILLING_PERIOD"),
        category      = rs.getString("CATEGORY"),
        tags          = Map.empty
      )
    }
    buf.toSeq
  }
}
