package com.pista.spark.sql.batch

import com.pista.spark.sql.test.DorisSubmitterIT

import com.pista.spark.sql.test.container.{ContainerSuite, PistaDorisContainer}
import com.pista.spark.sql.test.util.TestDataGenerator

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util

class SparkSQLSubmitterDorisIT extends BatchSubmitterIT {
  override protected def submitterTarget = DorisSubmitterIT
  private val query = "SELECT id, value FROM VALUES (1, 'one'), (2, 'two') AS input(id, value)"

  test("SparkSQLSubmitter within Spark 3.5.8 container Spark 3.5.8 output to container Doris") {
    val doris = ContainerSuite.doris
    val table = createTable(doris)
    submit(query, outputOptions(doris, table))
    val result = connectionForCount(doris.mysqlJdbcUrl, s"SELECT count() FROM pista_test.$table")
    assert(result == 2L)
  }

  test("packaged pipelines write to Doris and read it directly with a filter and projection") {
    val doris = ContainerSuite.doris
    val table = createTable(doris)
    submit(
      s"SELECT 3 AS id, 'ignored' AS value; $query",
      outputOptions(doris, table) + ("spark.pista.pipeline.enabled" -> "true"))
    val result = connectionForCount(doris.mysqlJdbcUrl, s"SELECT count() FROM pista_test.$table")
    assert(result == 2L)

    val read = submitSourceResult(Map(
      "spark.pista.pipeline.enabled" -> "true",
      "spark.pista.pipeline.input.format" -> "doris",
      "spark.pista.pipeline.input.path" -> s"pista_test.$table",
      "spark.pista.pipeline.input.filter" -> "trim(value) = 'two'",
      "spark.pista.pipeline.input.columns" -> "id",
      "spark.pista.pipeline.input.options.doris.fenodes" -> doris.internalFeEndpoint,
      "spark.pista.pipeline.input.options.doris.query.port" -> "9030",
      "spark.pista.pipeline.input.options.doris.user" -> "root",
      "spark.pista.pipeline.input.options.force.jdbc" -> "true"))
    assert(read.getExitCode == 0, read.getStderr)
    assert(read.getStdout.split("\n").map(_.replaceAll("\\s", ""))
      .filter(_.startsWith("|")).toSeq == Seq("|id|", "|2|"))
  }

  test("packaged YAML pipelines fit MLlib stages and deliver transformed columns to Doris") {
    val doris = ContainerSuite.doris
    val table = createMllibTable(doris)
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
         |  format: doris
         |  path: pista_test.$table
         |  mode: append
         |  columns: [id, flux_filled, category_idx, flux_scaled, flux_minmax]
         |  doris: {fenodes: ${doris.internalFeEndpoint}}
         |  options:
         |    doris.fenodes: ${doris.internalFeEndpoint}
         |    doris.query.port: "9030"
         |    doris.user: root
         |    doris.password: ""
         |""".stripMargin.getBytes(StandardCharsets.UTF_8))
    val conf = new util.HashMap[String, String]()
    conf.put("spark.pista.pipeline.config", yaml.getFileName.toString)

    val result = sparkRuntime.submitResult(None, util.Collections.emptyMap[String, String](),
      conf, Seq(yaml, script))

    assert(result.getExitCode == 0, result.getStderr)
    assert(connectionForCount(doris.mysqlJdbcUrl, s"SELECT count() FROM pista_test.$table") == 3L)
    assert(connectionForCount(doris.mysqlJdbcUrl, s"SELECT sum(flux_filled) FROM pista_test.$table") == 60L)
    assert(connectionForCount(doris.mysqlJdbcUrl, s"SELECT sum(category_idx) FROM pista_test.$table") == 2L)
    assert(connectionForCount(doris.mysqlJdbcUrl,
      s"SELECT count() FROM pista_test.$table WHERE abs(flux_scaled + 1) < 1e-9") == 1L)
    assert(connectionForCount(doris.mysqlJdbcUrl,
      s"SELECT count() FROM pista_test.$table WHERE abs(flux_scaled) < 1e-9") == 1L)
    assert(connectionForCount(doris.mysqlJdbcUrl,
      s"SELECT count() FROM pista_test.$table WHERE abs(flux_scaled - 1) < 1e-9") == 1L)
    assert(connectionForCount(doris.mysqlJdbcUrl,
      s"SELECT count() FROM pista_test.$table WHERE abs(flux_minmax - 0.5) < 1e-9") == 1L)
  }

  private def createTable(doris: PistaDorisContainer): String = {
    val table = TestDataGenerator.uniqueName("it_submit_doris").toLowerCase
    val connection = java.sql.DriverManager.getConnection(doris.mysqlJdbcUrl, "root", "")
    try {
      val statement = connection.createStatement()
      try {
        statement.execute("CREATE DATABASE IF NOT EXISTS pista_test")
        statement.execute(
          s"""CREATE TABLE pista_test.$table
             |(id INT, value VARCHAR(128))
             |DUPLICATE KEY(id)
             |DISTRIBUTED BY HASH(id) BUCKETS 2
             |PROPERTIES ("replication_num" = "2")""".stripMargin)
      } finally statement.close()
    } finally connection.close()
    table
  }

  private def createMllibTable(doris: PistaDorisContainer): String = {
    val table = TestDataGenerator.uniqueName("it_submit_doris_mllib").toLowerCase
    val connection = java.sql.DriverManager.getConnection(doris.mysqlJdbcUrl, "root", "")
    try {
      val statement = connection.createStatement()
      try {
        statement.execute("CREATE DATABASE IF NOT EXISTS pista_test")
        statement.execute(
          s"""CREATE TABLE pista_test.$table
             |(id INT, flux_filled DOUBLE, category_idx DOUBLE,
             | flux_scaled DOUBLE, flux_minmax DOUBLE)
             |DUPLICATE KEY(id)
             |DISTRIBUTED BY HASH(id) BUCKETS 2
             |PROPERTIES ("replication_num" = "2")""".stripMargin)
      } finally statement.close()
    } finally connection.close()
    table
  }

  private def outputOptions(doris: PistaDorisContainer, table: String): Map[String, String] =
    Map(
      "spark.pista.output.format" -> "doris",
      "spark.pista.output.path" -> s"pista_test.$table",
      "spark.pista.output.mode" -> "append",
      "spark.pista.doris.fenodes" -> doris.internalFeEndpoint,
      "spark.pista.doris.database" -> "pista_test",
      "spark.pista.doris.table" -> table,
      "spark.pista.doris.feQueryPort" -> "9030",
      "spark.pista.doris.user" -> "root",
      "spark.pista.doris.password" -> "",
      // DorisWriter's small-data path uses OutputConfig.options for JDBC.
      "spark.pista.output.options.doris.fenodes" -> doris.internalFeEndpoint,
      "spark.pista.output.options.doris.query.port" -> "9030",
      "spark.pista.output.options.doris.user" -> "root",
      "spark.pista.output.options.doris.password" -> "")

  private def connectionForCount(url: String, sql: String): Long = {
    val connection = java.sql.DriverManager.getConnection(url, "root", "")
    try {
      val result = connection.createStatement().executeQuery(sql)
      try { assert(result.next()); result.getLong(1) }
      finally result.close()
    } finally connection.close()
  }
}
