package com.pista.spark.sql.batch

import com.pista.spark.sql.test.ClickHouseSubmitterIT

import com.pista.spark.sql.test.container.{ContainerSuite, PistaClickHouseContainer}
import com.pista.spark.sql.test.util.TestDataGenerator

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util

class SparkSQLSubmitterClickHouseIT extends BatchSubmitterIT {
  override protected def submitterTarget = ClickHouseSubmitterIT
  private val query = "SELECT id, value FROM VALUES (1, 'one'), (2, 'two') AS input(id, value)"

  test("SparkSQLSubmitter outputs ClickHouse in a Spark 3.5.8 container") {
    val clickhouse = ContainerSuite.clickhouse
    val table = createTable(clickhouse)
    submit(query, outputOptions(clickhouse, table))
    assert(clickhouse.queryLong(s"SELECT count() FROM pista_test.$table") == 2L)
  }

  test("packaged pipelines write to ClickHouse and read it directly with a filter and projection") {
    val clickhouse = ContainerSuite.clickhouse
    val table = createTable(clickhouse)
    submit(
      s"SELECT 3 AS id, 'ignored' AS value; $query",
      outputOptions(clickhouse, table) + ("spark.pista.pipeline.enabled" -> "true"))
    assert(clickhouse.queryLong(s"SELECT count() FROM pista_test.$table") == 2L)

    val result = submitSourceResult(Map(
      "spark.pista.pipeline.enabled" -> "true",
      "spark.pista.pipeline.input.format" -> "clickhouse",
      "spark.pista.pipeline.input.path" -> s"pista_test.$table",
      "spark.pista.pipeline.input.filter" -> "id = 2",
      "spark.pista.pipeline.input.columns" -> "value",
      "spark.pista.pipeline.input.options.clickhouse.host" -> clickhouse.internalNodeHost(0),
      "spark.pista.pipeline.input.options.clickhouse.port" -> "8123",
      "spark.pista.pipeline.input.options.clickhouse.username" -> clickhouse.username,
      "spark.pista.pipeline.input.options.clickhouse.password" -> clickhouse.userPassword,
      "spark.pista.pipeline.input.options.force.jdbc" -> "true"))
    assert(result.getExitCode == 0, result.getStderr)
    assert(result.getStdout.split("\n").map(_.replaceAll("\\s", ""))
      .filter(_.startsWith("|")).toSeq == Seq("|value|", "|two|"))
  }

  test("packaged YAML pipelines localize both files and deliver the final query to ClickHouse") {
    val clickhouse = ContainerSuite.clickhouse
    val table = createTable(clickhouse)
    val script = Files.createTempFile("pista-it-yaml-", ".sql")
    val yaml = Files.createTempFile("pista-it-yaml-", ".yaml")
    ContainerSuite.registerPath(script)
    ContainerSuite.registerPath(yaml)
    Files.write(script, s"SELECT 3 AS id, 'ignored' AS value; $query".getBytes(StandardCharsets.UTF_8))
    Files.write(yaml,
      s"""input: {sqlFile: ${script.getFileName}}
         |output:
         |  format: clickhouse
         |  path: pista_test.$table
         |  mode: append
         |  clickhouse: {host: ${clickhouse.internalNodeHost(0)}, port: 8123}
         |""".stripMargin.getBytes(StandardCharsets.UTF_8))
    val conf = new util.HashMap[String, String]()
    conf.put("spark.pista.pipeline.config", yaml.getFileName.toString)
    conf.put("spark.pista.output.options.clickhouse.username", clickhouse.username)
    conf.put("spark.pista.output.options.clickhouse.password", clickhouse.userPassword)

    val result = sparkRuntime.submitResult(None, util.Collections.emptyMap[String, String](),
      conf, Seq(yaml, script))

    assert(result.getExitCode == 0, result.getStderr)
    assert(clickhouse.queryLong(s"SELECT count() FROM pista_test.$table") == 2L)
    assert(clickhouse.queryLong(s"SELECT sum(id) FROM pista_test.$table") == 3L)
  }

  test("packaged YAML pipelines fit MLlib stages and deliver transformed columns to ClickHouse") {
    val clickhouse = ContainerSuite.clickhouse
    val table = createMllibTable(clickhouse)
    val script = Files.createTempFile("pista-it-mllib-", ".sql")
    val yaml = Files.createTempFile("pista-it-mllib-", ".yaml")
    ContainerSuite.registerPath(script)
    ContainerSuite.registerPath(yaml)
    Files.write(script,
      """SELECT 1 AS id, 'b' AS category, CAST(10.0 AS DOUBLE) AS flux
        |UNION ALL SELECT 2, 'a', CAST(NULL AS DOUBLE)
        |UNION ALL SELECT 3, 'b', CAST(30.0 AS DOUBLE)
        |""".stripMargin.getBytes(StandardCharsets.UTF_8))
    Files.write(yaml,
      s"""input: {sqlFile: ${script.getFileName}}
         |transformation:
         |  stages:
         |    - name: Imputer
         |      params: {inputCols: [flux], outputCols: [flux_filled], strategy: mean}
         |    - name: StringIndexer
         |      params: {inputCol: category, outputCol: category_idx, stringOrderType: alphabetAsc}
         |    - name: StandardScaler
         |      params: {inputCol: flux_filled, outputCol: flux_scaled, withStd: true}
         |    - name: MinMaxScaler
         |      params: {inputCol: flux_filled, outputCol: flux_minmax}
         |output:
         |  format: clickhouse
         |  path: pista_test.$table
         |  mode: append
         |  columns: [id, flux_filled, category_idx, flux_scaled, flux_minmax]
         |  clickhouse: {host: ${clickhouse.internalNodeHost(0)}, port: 8123}
         |""".stripMargin.getBytes(StandardCharsets.UTF_8))
    val conf = new util.HashMap[String, String]()
    conf.put("spark.pista.pipeline.config", yaml.getFileName.toString)
    conf.put("spark.pista.output.options.clickhouse.username", clickhouse.username)
    conf.put("spark.pista.output.options.clickhouse.password", clickhouse.userPassword)

    val result = sparkRuntime.submitResult(None, util.Collections.emptyMap[String, String](),
      conf, Seq(yaml, script))

    assert(result.getExitCode == 0, result.getStderr)
    assert(clickhouse.queryLong(s"SELECT count() FROM pista_test.$table") == 3L)
    assert(clickhouse.queryLong(s"SELECT sum(flux_filled) FROM pista_test.$table") == 60L)
    assert(clickhouse.queryLong(s"SELECT sum(category_idx) FROM pista_test.$table") == 2L)
    assert(clickhouse.queryLong(
      s"SELECT count() FROM pista_test.$table WHERE abs(flux_scaled + 1) < 1e-9") == 1L)
    assert(clickhouse.queryLong(
      s"SELECT count() FROM pista_test.$table WHERE abs(flux_scaled) < 1e-9") == 1L)
    assert(clickhouse.queryLong(
      s"SELECT count() FROM pista_test.$table WHERE abs(flux_scaled - 1) < 1e-9") == 1L)
    assert(clickhouse.queryLong(
      s"SELECT count() FROM pista_test.$table WHERE abs(flux_minmax - 0.5) < 1e-9") == 1L)
  }

  private def createTable(clickhouse: PistaClickHouseContainer): String = {
    val table = TestDataGenerator.uniqueName("it_submit_ck").toLowerCase
    clickhouse.executeOnEntry(
      s"""CREATE TABLE pista_test.$table ON CLUSTER ck_cluster
         |(id Int32, value String)
         |ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/$table', '{replica}')
         |ORDER BY id""".stripMargin)
    table
  }

  private def createMllibTable(clickhouse: PistaClickHouseContainer): String = {
    val table = TestDataGenerator.uniqueName("it_submit_ck_mllib").toLowerCase
    clickhouse.executeOnEntry(
      s"""CREATE TABLE pista_test.$table ON CLUSTER ck_cluster
         |(id Int32, flux_filled Float64, category_idx Float64,
         | flux_scaled Float64, flux_minmax Float64)
         |ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/$table', '{replica}')
         |ORDER BY id""".stripMargin)
    table
  }

  private def outputOptions(clickhouse: PistaClickHouseContainer, table: String): Map[String, String] =
    Map(
      "spark.pista.output.format" -> "clickhouse",
      "spark.pista.output.path" -> s"pista_test.$table",
      "spark.pista.output.mode" -> "append",
      "spark.pista.clickhouse.machine.count" -> "1",
      "spark.pista.clickhouse.host" -> clickhouse.internalNodeHost(0),
      "spark.pista.clickhouse.port" -> "8123",
      "spark.pista.output.options.clickhouse.username" -> clickhouse.username,
      "spark.pista.output.options.clickhouse.password" -> clickhouse.userPassword)
}
