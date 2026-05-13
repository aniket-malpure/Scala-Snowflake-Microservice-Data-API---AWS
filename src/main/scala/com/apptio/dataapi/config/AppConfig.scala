package com.apptio.dataapi.config

import com.typesafe.config.{Config, ConfigFactory}

final case class ServerConfig(host: String, port: Int)

final case class SnowflakeConfig(
  account:   String,
  user:      String,
  password:  String,
  database:  String,
  schema:    String,
  warehouse: String,
  role:      String
)

final case class DatadogConfig(
  host:    String,
  port:    Int,
  prefix:  String,
  enabled: Boolean
)

final case class SparkConfig(
  s3InputPath:    String,
  snowflakeTable: String,
  partitions:     Int
)

final case class AppConfig(
  server:    ServerConfig,
  snowflake: SnowflakeConfig,
  datadog:   DatadogConfig,
  spark:     SparkConfig
)

object AppConfig {

  def load(): AppConfig = load(ConfigFactory.load())

  def load(config: Config): AppConfig = AppConfig(
    server = ServerConfig(
      host = config.getString("server.host"),
      port = config.getInt("server.port")
    ),
    snowflake = SnowflakeConfig(
      account   = config.getString("snowflake.account"),
      user      = config.getString("snowflake.user"),
      password  = config.getString("snowflake.password"),
      database  = config.getString("snowflake.database"),
      schema    = config.getString("snowflake.schema"),
      warehouse = config.getString("snowflake.warehouse"),
      role      = config.getString("snowflake.role")
    ),
    datadog = DatadogConfig(
      host    = config.getString("datadog.host"),
      port    = config.getInt("datadog.port"),
      prefix  = config.getString("datadog.prefix"),
      enabled = config.getBoolean("datadog.enabled")
    ),
    spark = SparkConfig(
      s3InputPath    = config.getString("spark.s3InputPath"),
      snowflakeTable = config.getString("spark.snowflakeTable"),
      partitions     = config.getInt("spark.partitions")
    )
  )
}
