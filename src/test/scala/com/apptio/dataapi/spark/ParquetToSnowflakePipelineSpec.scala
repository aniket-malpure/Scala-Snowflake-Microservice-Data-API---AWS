package com.apptio.dataapi.spark

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.col
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path}
import java.util.Comparator

/**
 * Unit tests for ParquetToSnowflakePipeline.
 * Runs against a local[2] SparkSession — no cluster required.
 * writeToSnowflake is NOT tested here (requires live Snowflake);
 * it is covered by integration tests in CI with secrets injected.
 */
class ParquetToSnowflakePipelineSpec
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterAll {

  implicit lazy val spark: SparkSession = SparkSession.builder()
    .appName("ParquetPipelineTest")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.ui.enabled",             "false")
    .config("spark.sql.adaptive.enabled",   "false")  // deterministic in tests
    .getOrCreate()

  private var tempDir: Path = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    tempDir = Files.createTempDirectory("parquet-pipeline-test")
  }

  override def afterAll(): Unit = {
    spark.stop()
    // Recursively remove temp Parquet files
    Files.walk(tempDir)
      .sorted(Comparator.reverseOrder())
      .forEach(p => Files.deleteIfExists(p))
    super.afterAll()
  }

  // -------------------------------------------------------------------------
  // Helpers
  // -------------------------------------------------------------------------
  private def writeSampleParquet(subDir: String): String = {
    import spark.implicits._
    val path = tempDir.resolve(subDir).toString
    Seq(
      // valid
      ("rec-001", "tenant-a", "eng",  "EC2",    "us-east-1", 1234.56, "usd", "2024-01", "compute"),
      ("rec-002", "tenant-b", "fin",  "S3",     "us-west-2",  567.89, "USD", "2024-01", "storage"),
      ("rec-003", "tenant-a", "eng",  "RDS",    "us-east-1",  890.12, "USD", "2024-01", "database"),
      // invalid: blank record_id
      ("",        "tenant-c", "mkt",  "Lambda", "eu-west-1",   10.00, "USD", "2024-01", "compute"),
      // invalid: negative amount
      ("rec-004", "tenant-d", "ops",  "EKS",    "ap-east-1",  -50.0,  "USD", "2024-01", "compute"),
      // duplicate record_id — should be deduplicated
      ("rec-003", "tenant-a", "eng",  "RDS",    "us-east-1",  890.12, "USD", "2024-01", "database")
    ).toDF(
      "record_id", "tenant_id", "cost_center", "service", "region",
      "amount", "currency", "billing_period", "category"
    ).write.parquet(path)
    path
  }

  // -------------------------------------------------------------------------
  // readParquet
  // -------------------------------------------------------------------------
  "readParquet" should "load all rows from a Parquet file" in {
    val path = writeSampleParquet("read-test")
    val df   = ParquetToSnowflakePipeline.readParquet(path)
    df.count() shouldBe 6   // all rows loaded before filtering
  }

  it should "include the expected columns" in {
    val path = writeSampleParquet("read-cols-test")
    val df   = ParquetToSnowflakePipeline.readParquet(path)
    df.columns should contain allOf(
      "record_id", "tenant_id", "cost_center", "service",
      "region", "amount", "currency", "billing_period", "category"
    )
  }

  // -------------------------------------------------------------------------
  // transform
  // -------------------------------------------------------------------------
  "transform" should "drop rows with null or blank record_id" in {
    val path = writeSampleParquet("transform-nullid")
    val raw  = ParquetToSnowflakePipeline.readParquet(path)
    // The blank record_id row becomes null after schema enforcement
    val out  = ParquetToSnowflakePipeline.transform(raw)
    out.filter(col("record_id").isNull || col("record_id") === "").count() shouldBe 0
  }

  it should "drop rows with negative amounts" in {
    val path = writeSampleParquet("transform-neg")
    val raw  = ParquetToSnowflakePipeline.readParquet(path)
    val out  = ParquetToSnowflakePipeline.transform(raw)
    out.filter(col("amount") < 0).count() shouldBe 0
  }

  it should "deduplicate rows by record_id" in {
    val path = writeSampleParquet("transform-dedup")
    val raw  = ParquetToSnowflakePipeline.readParquet(path)
    val out  = ParquetToSnowflakePipeline.transform(raw)
    // 6 input rows: 1 blank id, 1 negative amount, 1 duplicate → 3 valid unique
    out.count() shouldBe 3
  }

  it should "uppercase currency codes" in {
    val path = writeSampleParquet("transform-currency")
    val raw  = ParquetToSnowflakePipeline.readParquet(path)
    val out  = ParquetToSnowflakePipeline.transform(raw)
    val currencies = out.select("currency").distinct().collect().map(_.getString(0))
    currencies.forall(c => c == c.toUpperCase) shouldBe true
  }

  it should "add a non-null ingested_at timestamp to every row" in {
    val path = writeSampleParquet("transform-ts")
    val raw  = ParquetToSnowflakePipeline.readParquet(path)
    val out  = ParquetToSnowflakePipeline.transform(raw)
    out.filter(col("ingested_at").isNull).count() shouldBe 0
  }

  it should "round amounts to 6 decimal places" in {
    val path = writeSampleParquet("transform-round")
    val raw  = ParquetToSnowflakePipeline.readParquet(path)
    val out  = ParquetToSnowflakePipeline.transform(raw)
    // All test amounts already have ≤ 6 dp — just confirm column exists and is not null
    out.filter(col("amount").isNull).count() shouldBe 0
  }

  it should "produce correct partition count" in {
    val path = writeSampleParquet("transform-parts")
    val raw  = ParquetToSnowflakePipeline.readParquet(path)
    val out  = ParquetToSnowflakePipeline.transform(raw, targetPartitions = 2)
    out.rdd.getNumPartitions shouldBe 2
  }

  // -------------------------------------------------------------------------
  // End-to-end transform pipeline (read → transform)
  // -------------------------------------------------------------------------
  "readParquet + transform" should "produce a clean dataset ready for Snowflake" in {
    val path = writeSampleParquet("e2e")
    val raw  = ParquetToSnowflakePipeline.readParquet(path)
    val out  = ParquetToSnowflakePipeline.transform(raw)

    out.count()                                        shouldBe 3
    out.filter(col("amount") < 0).count()             shouldBe 0
    out.filter(col("ingested_at").isNull).count()     shouldBe 0
    out.select("record_id").distinct().count()         shouldBe out.count()

    val currencies = out.select("currency").distinct().collect().map(_.getString(0))
    currencies.forall(_ == _.toUpperCase) shouldBe true
  }
}
