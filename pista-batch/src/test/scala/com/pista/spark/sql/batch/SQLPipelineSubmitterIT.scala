package com.pista.spark.sql.batch

import com.pista.spark.sql.test.container.ContainerSuite

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util

/** Exercises pipeline mode through the packaged spark-submit entry point. */
class SQLPipelineSubmitterIT extends BatchSubmitterIT {
  test("a configured pipeline prints only the final query result") {
    val result = submitResult(
      """SELECT 'first_result' AS pipeline_value;
        |SELECT 'final_result' AS pipeline_value""".stripMargin,
      Map("spark.pista.pipeline.enabled" -> "true", "spark.pista.output.format" -> "console"))
    assert(result.getExitCode == 0, result.getStderr)
    val rows = result.getStdout.split("\n").map(_.trim).filter(_.startsWith("|"))
    assert(rows.count(_.contains("final_result")) == 1)
    assert(!rows.exists(_.contains("first_result")))
  }

  test("packaged SQL writes Hive, overwrites old rows, and cleans staging files on success") {
    val table = uniqueHiveTable("pista_hive_overwrite")
    try {
      val result = submitResult(
        s"""CREATE TABLE default.$table (id INT, value STRING) USING hive;
           |INSERT INTO default.$table VALUES (1, 'old'), (2, 'old');
           |INSERT OVERWRITE TABLE default.$table SELECT id, value FROM VALUES (1, 'new'), (2, 'new'), (3, 'new') AS source(id, value);
           |SELECT id, value FROM default.$table ORDER BY id""".stripMargin,
        Map("spark.pista.output.format" -> "console"))
      assert(result.getExitCode == 0, result.getStderr)
      val rows = result.getStdout.split("\n").map(_.replaceAll("\\s", "")).filter(_.startsWith("|")).toSeq
      assert(rows == Seq("|id|value|", "|1|new|", "|2|new|", "|3|new|"))
      assert(stagingDirectories() == 0)
    } finally {
      val drop = submitResult(s"DROP TABLE IF EXISTS default.$table", Map.empty[String, String])
      assert(drop.getExitCode == 0, drop.getStderr)
    }
    assert(stagingDirectories() == 0)
  }

  test("packaged YAML pipelines read a Hive table and fit MLlib stages before console delivery") {
    val table = uniqueHiveTable("pista_hive_mllib")
    val yaml = Files.createTempFile("pista-it-hive-mllib-", ".yaml")
    ContainerSuite.registerPath(yaml)
    try {
      val setup = submitResult(
        s"""CREATE TABLE default.$table (id INT, category STRING, flux DOUBLE) USING hive;
           |INSERT INTO default.$table VALUES (1, 'b', 10.0), (2, 'a', NULL), (3, 'b', 30.0)""".stripMargin,
        Map("spark.pista.output.format" -> "console"))
      assert(setup.getExitCode == 0, setup.getStderr)
      Files.write(yaml,
        s"""input: {table: default.$table}
           |transformation:
           |  stages:
           |    - name: Imputer
           |      params: {inputCols: [flux], outputCols: [flux_filled], strategy: mean}
           |    - name: StringIndexer
           |      params: {inputCol: category, outputCol: category_idx, stringOrderType: alphabetAsc}
           |output:
           |  format: console
           |  columns: [id, flux_filled, category_idx]
           |  options: {numRows: 10}
           |""".stripMargin.getBytes(StandardCharsets.UTF_8))
      val conf = new util.HashMap[String, String]()
      conf.put("spark.pista.pipeline.config", yaml.getFileName.toString)

      val result = sparkRuntime.submitResult(None, util.Collections.emptyMap[String, String](),
        conf, Seq(yaml))

      assert(result.getExitCode == 0, result.getStderr)
      val rows = result.getStdout.split("\n").map(_.replaceAll("\\s", "")).filter(_.startsWith("|")).toSeq
      assert(rows.head == "|id|flux_filled|category_idx|")
      assert(rows.tail.toSet == Set("|1|10.0|1.0|", "|2|20.0|0.0|", "|3|30.0|1.0|"))
    } finally {
      val drop = submitResult(s"DROP TABLE IF EXISTS default.$table", Map.empty[String, String])
      assert(drop.getExitCode == 0, drop.getStderr)
    }
  }

  test("data quality metrics complete on the final write with scalar scaling enabled") {
    val suffix = java.util.UUID.randomUUID().toString.replace("-", "").take(8)
    val script = Files.createTempFile("pista-it-dq-mllib-", ".sql")
    val yaml = Files.createTempFile("pista-it-dq-mllib-", ".yaml")
    ContainerSuite.registerPath(script)
    ContainerSuite.registerPath(yaml)
    val outputDir = s"/opt/spark/work-dir/pista-it-dq-output-$suffix"
    val metricsDir = s"/opt/spark/work-dir/pista-it-dq-metrics-$suffix"
    try {
      Files.write(script,
        """SELECT id,
          |       CASE WHEN id % 20 = 0 THEN CAST(NULL AS DOUBLE) ELSE CAST(id AS DOUBLE) END AS flux
          |FROM range(1000)""".stripMargin.getBytes(StandardCharsets.UTF_8))
      Files.write(yaml,
        s"""input: {sqlFile: ${script.getFileName}}
           |transformation:
           |  stages:
           |    - name: StandardScaler
           |      params: {inputCol: flux, outputCol: flux_scaled, withStd: true}
           |output:
           |  format: parquet
           |  path: "$outputDir"
           |  mode: overwrite
           |  columns: [id, flux, flux_scaled]
           |""".stripMargin.getBytes(StandardCharsets.UTF_8))
      val conf = new util.HashMap[String, String]()
      conf.put("spark.pista.pipeline.config", yaml.getFileName.toString)
      conf.put("spark.pista.metrics.enabled", "true")
      conf.put("spark.pista.metrics.output.path", metricsDir)

      val result = sparkRuntime.submitResult(None, util.Collections.emptyMap[String, String](),
        conf, Seq(yaml, script))

      assert(result.getExitCode == 0, result.getStderr)
      val metricsResult = sparkRuntime.execInContainer(
        "bash", "-lc", s"cat $metricsDir/data_quality_metrics.jsonl")
      assert(metricsResult.getExitCode == 0, metricsResult.getStderr)
      val mapper = new com.fasterxml.jackson.databind.ObjectMapper()
      val records = metricsResult.getStdout.split("\n").iterator
        .filter(_.trim.nonEmpty).map(mapper.readTree).toSeq
      val quality = records.find(_.path("columnStats").has("flux")).getOrElse(
        fail("No data quality metric found for flux"))
      assert(quality.path("totalRecords").asLong() == 1000L)
      assert(quality.path("columnStats").path("flux").path("nullCount").asLong() == 50L)
      assert(math.abs(
        quality.path("columnStats").path("flux").path("nullRatio").asDouble() - 0.05) < 1e-9)
      assert(quality.path("columnStats").path("flux_scaled").path("nullCount").asLong() == 50L)
    } finally {
      Files.deleteIfExists(script)
      Files.deleteIfExists(yaml)
    }
  }

  private def uniqueHiveTable(prefix: String): String =
    s"${prefix}_${java.util.UUID.randomUUID().toString.replace("-", "").take(8)}"

  private def stagingDirectories(): Int = {
    val result = sparkRuntime.execInContainer(
      "bash", "-lc", "find /opt/spark/work-dir/spark-warehouse -maxdepth 4 -type d -name _temporary | wc -l")
    assert(result.getExitCode == 0, result.getStderr)
    result.getStdout.trim.toInt
  }
}
