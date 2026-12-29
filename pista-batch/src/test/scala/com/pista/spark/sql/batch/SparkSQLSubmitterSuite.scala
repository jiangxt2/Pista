package com.pista.spark.sql.batch

import com.pista.spark.errors.{PistaConfigException, PistaExecutionException, PistaSQLFileException, PistaWriterException}
import com.pista.spark.sql.functions.PistaFunctionInstaller
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.io.{File, PrintWriter}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util

/**
 * SparkSQLSubmitter core process test
 *
 * Covers SQL execution, templates, multiple statements, output, error policies, catalog registration, and parameters.
 *
 */
class SparkSQLSubmitterSuite extends AnyFunSuite with BeforeAndAfterAll {

  val outputPath = "/tmp/spark-sql-submitter-suite-output"
  val sqlFilePath = "/tmp/spark-sql-submitter-suite-test.sql"

  override def beforeAll(): Unit = {
    val spark = SparkSession
      .builder
      .master("local[2]")
      .enableHiveSupport
      .getOrCreate

    spark.sparkContext.setLogLevel("INFO")

    PistaFunctionInstaller.install(SparkSQLSubmitter.sparkSession)
    deleteDirectory(new File(outputPath))
  }

  override def afterAll(): Unit = {
    resetOutputConfig()
    deleteDirectory(new File(outputPath))
    new File(sqlFilePath).delete()
  }

  private def deleteDirectory(dir: File): Unit =
    if (dir.exists()) {
      Option(dir.listFiles()).foreach(_.foreach { f =>
        if (f.isDirectory) deleteDirectory(f) else f.delete()
      })
      dir.delete()
    }

  private def resetOutputConfig(): Unit = {
    val spark = SparkSQLSubmitter.sparkSession
    spark.conf.set("spark.pista.output.format", "console")
    spark.conf.set("spark.pista.output.path", "")
    spark.conf.set("spark.pista.output.errorPolicy", "fail-fast")
    spark.conf.set("spark.pista.processor.enabled", "false")
    spark.conf.set("spark.pista.processor.classes", "")
    spark.conf.set("spark.pista.processor.errorPolicy", "fail-fast")
    spark.conf.set("spark.pista.metrics.enabled", "false")
  }

  private def withConfiguredJob(
      sql: Option[String],
      pipeline: Boolean)(run: (SparkSession, String) => Unit): Unit = {
    val spark = SparkSQLSubmitter.sparkSession.newSession()
    val temp = Files.createTempDirectory("pista-configured-job")
    val script = temp.resolve("job.sql")
    val output = temp.resolve("output").toString
    try {
      sql.foreach { content =>
        Files.write(script, content.getBytes(StandardCharsets.UTF_8))
        spark.conf.set("spark.pista.sqlFile_", script.toString)
      }
      spark.conf.set("spark.pista.pipeline.enabled", pipeline)
      spark.conf.set("spark.pista.output.format", "parquet")
      spark.conf.set("spark.pista.output.mode", "append")
      spark.conf.set("spark.pista.output.path", output)
      run(spark, output)
    } finally deleteDirectory(temp.toFile)
  }

  test("configured SQL jobs retain legacy routing or deliver only the final pipeline query") {
    val sql =
      """CREATE TEMP VIEW pipeline_values AS SELECT 7 AS id;
        |SELECT 1 AS id;
        |WITH result AS (SELECT id + :offset AS id FROM pipeline_values)
        |SELECT id FROM result""".stripMargin
    Seq(false -> Seq(1, 9), true -> Seq(9)).foreach { case (pipeline, expected) =>
      withConfiguredJob(Some(sql), pipeline) { (spark, output) =>
        spark.conf.set("spark.pista.params.offset", "2")
        spark.conf.set("spark.pista.params.offset.type", "int")
        SparkSQLSubmitter.submitConfiguredJob(spark)
        assert(spark.read.parquet(output).collect().map(_.getInt(0)).sorted.toSeq == expected)
      }
    }
  }

  test("localized YAML and SQL files reuse typed parameters and honor explicit overrides") {
    withConfiguredJob(None, pipeline = true) { (spark, output) =>
      val temp = new File(output).toPath.getParent
      val script = Files.createTempFile(temp, "pipeline-", ".sql")
      val yaml = Files.createTempFile(temp, "pipeline-", ".yml")
      Files.write(script, "SELECT 99 AS id; SELECT :offset + 1 AS id".getBytes(StandardCharsets.UTF_8))
      Files.write(yaml,
        s"""input:
           |  sqlFile: ${script.getFileName}
           |output:
           |  format: parquet
           |  path: "${temp.resolve("unused")}"
           |  columns: [id]
           |params:
           |  offset: {value: 2, type: int}
           |""".stripMargin.getBytes(StandardCharsets.UTF_8))
      spark.sparkContext.addFile(script.toString)
      spark.sparkContext.addFile(yaml.toString)
      spark.conf.unset("spark.pista.pipeline.enabled")
      spark.conf.set("spark.pista.pipeline.config", yaml.getFileName.toString)
      spark.conf.set("spark.pista.params.offset", "4")

      SparkSQLSubmitter.submitConfiguredJob(spark)

      assert(spark.read.parquet(output).collect().map(_.getInt(0)).toSeq == Seq(5))
      assert(!Files.exists(temp.resolve("unused")))
      assert(spark.conf.getOption("spark.pista.sqlFile_").isEmpty)
      assert(spark.conf.getOption("spark.pista.params.offset.type").isEmpty)
      assert(spark.conf.get("spark.pista.params.offset") == "4")
    }
  }

  test("YAML input can read Parquet and project filtered rows") {
    withConfiguredJob(None, pipeline = true) { (spark, output) =>
      val temp = new File(output).toPath.getParent
      val input = temp.resolve("source")
      val yaml = temp.resolve("pipeline.yaml")
      spark.sql("SELECT * FROM VALUES (1, 'one'), (2, 'two') AS source(id, value)")
        .write.parquet(input.toString)
      Files.write(yaml,
        s"""input:
           |  format: parquet
           |  path: "$input"
           |  filter: id = 2
           |  columns: [value]
           |""".stripMargin.getBytes(StandardCharsets.UTF_8))
      spark.conf.set("spark.pista.pipeline.config", yaml.toString)

      SparkSQLSubmitter.submitConfiguredJob(spark)

      assert(spark.read.parquet(output).collect().map(_.getString(0)).toSeq == Seq("two"))
    }
  }

  test("conflicting input selectors fail before SQL and release YAML defaults") {
    withConfiguredJob(Some("CREATE TEMP VIEW yaml_side_effect AS SELECT 1; SELECT 1"), pipeline = true) {
      (spark, output) =>
        val yaml = new File(output).toPath.resolveSibling("pipeline.yaml")
        Files.write(yaml, "input: {table: existing_table}\n".getBytes(StandardCharsets.UTF_8))
        spark.conf.set("spark.pista.pipeline.config", yaml.toString)

        val error = intercept[PistaConfigException](SparkSQLSubmitter.submitConfiguredJob(spark))

        assert(error.getMessage.contains("exactly one"))
        assert(!spark.catalog.tableExists("yaml_side_effect"))
        assert(spark.conf.getOption("spark.pista.pipeline.input.table").isEmpty)
    }
  }

  test("a pipeline rejects a final INSERT or DDL before it changes Spark state") {
    val prefix = "CREATE TEMP VIEW pipeline_destination AS SELECT 1 AS id;"
    Seq(
      "INSERT OVERWRITE DIRECTORY '${writePath}' USING parquet SELECT 2 AS id",
      "DROP VIEW pipeline_destination"
    ).foreach { command =>
      withConfiguredJob(Some(prefix + command), pipeline = true) { (spark, output) =>
        spark.conf.set("spark.pista.params.writePath", output)
        val error = intercept[PistaExecutionException](SparkSQLSubmitter.submitConfiguredJob(spark))
        assert(error.getErrorClass == "PISTA_PIPELINE_FINAL_QUERY_REQUIRED")
        assert(spark.catalog.tableExists("pipeline_destination"))
        assert(!new File(output).exists())
      }
    }
  }

  test("pipeline output failure does not execute processor callbacks") {
    withConfiguredJob(Some("SELECT 1 AS id; SELECT 2 AS id"), pipeline = true) { (spark, output) =>
      Files.createFile(new File(output).toPath)
      CallbackTrackingProcessor.reset()
      spark.conf.set("spark.pista.processor.enabled", true)
      spark.conf.set("spark.pista.processor.classes", classOf[CallbackTrackingProcessor].getName)
      spark.conf.set("spark.pista.output.errorPolicy", "continue-on-error")
      val error = intercept[PistaExecutionException](SparkSQLSubmitter.submitConfiguredJob(spark))
      assert(error.getErrorClass == "PISTA_SQL_EXECUTION_FAILED")
      assert(CallbackTrackingProcessor.processCount.get() == 1)
      assert(CallbackTrackingProcessor.callbackCount.get() == 0)
    }
  }

  test("direct file input filters before projection and materializes before delivering selected columns") {
    withConfiguredJob(None, pipeline = true) { (spark, output) =>
      val input = new File(output).toPath.resolveSibling("input")
      val checkpoint = input.resolveSibling("checkpoint")
      spark.sql("SELECT * FROM VALUES (1, 'one'), (2, 'two') AS input(id, value)")
        .write.parquet(input.toString)
      spark.conf.set("spark.pista.pipeline.input.format", "parquet")
      spark.conf.set("spark.pista.pipeline.input.path", input.toString)
      spark.conf.set("spark.pista.pipeline.input.filter", "id = 2")
      spark.conf.set("spark.pista.pipeline.input.columns", "value")
      spark.conf.set("spark.pista.pipeline.output.columns", "value")
      spark.conf.set("spark.pista.pipeline.materialize.path", checkpoint.toUri.toString)
      SparkSQLSubmitter.submitConfiguredJob(spark)
      val result = spark.read.parquet(output)
      assert(result.columns.toSeq == Seq("value"))
      assert(result.collect().map(_.getString(0)).toSeq == Seq("two"))
      assert(new File(checkpoint.toString).list().isEmpty)
    }
  }

  test("direct catalog input fails on unknown columns and releases its materialization on write failure") {
    withConfiguredJob(None, pipeline = true) { (spark, output) =>
      spark.sql("CREATE TEMP VIEW pipeline_source AS SELECT 2 AS id")
      val checkpoint = new File(output).toPath.resolveSibling("checkpoint")
      spark.conf.set("spark.pista.pipeline.input.table", "pipeline_source")
      spark.conf.set("spark.pista.pipeline.input.columns", "unknown")
      intercept[RuntimeException](SparkSQLSubmitter.submitConfiguredJob(spark))
      assert(!new File(output).exists())

      spark.conf.unset("spark.pista.pipeline.input.columns")
      spark.conf.set("spark.pista.pipeline.materialize.path", checkpoint.toUri.toString)
      Files.createFile(new File(output).toPath)
      intercept[RuntimeException](SparkSQLSubmitter.submitConfiguredJob(spark))
      assert(new File(checkpoint.toString).list().isEmpty)
    }
  }

  test("a pipeline requires exactly one input") {
    withConfiguredJob(None, pipeline = true) { (spark, _) =>
      val missing = intercept[PistaConfigException] {
        SparkSQLSubmitter.submitConfiguredJob(spark)
      }
      assert(missing.getErrorClass == "PISTA_CONFIG_INVALID_VALUE")
      spark.conf.set("spark.pista.pipeline.input.table", "source")
      spark.conf.set("spark.pista.pipeline.input.format", "parquet")
      val conflicting = intercept[PistaConfigException] {
        SparkSQLSubmitter.submitConfiguredJob(spark)
      }
      assert(conflicting.getErrorClass == "PISTA_CONFIG_INVALID_VALUE")
    }
  }

  test("an invalid column list fails before the pipeline can execute SQL or deliver all columns") {
    val sql = "CREATE TEMP VIEW pipeline_projection AS SELECT 1 AS id; SELECT * FROM pipeline_projection"
    withConfiguredJob(Some(sql), pipeline = true) { (spark, output) =>
      for {
        direction <- Seq("input", "output")
        columns <- Seq(",", "id,", " , ")
      } {
        val key = s"spark.pista.pipeline.$direction.columns"
        spark.conf.set(key, columns)
        val error = intercept[PistaConfigException](SparkSQLSubmitter.submitConfiguredJob(spark))
        assert(error.getErrorClass == "PISTA_CONFIG_INVALID_VALUE")
        assert(error.getMessage.contains(key))
        assert(!spark.catalog.tableExists("pipeline_projection"))
        assert(!new File(output).exists())
        spark.conf.unset(key)
      }
    }
  }

  test("a pipeline with a missing or blank file output path fails before running SQL") {
    val sql = "CREATE TEMP VIEW pipeline_no_destination AS SELECT 1 AS id; SELECT * FROM pipeline_no_destination"
    withConfiguredJob(Some(sql), pipeline = true) { (spark, _) =>
      val key = "spark.pista.output.path"
      spark.conf.unset(key)
      for (path <- Seq(None, Some(" "))) {
        path.foreach(spark.conf.set(key, _))
        val error = intercept[PistaWriterException](SparkSQLSubmitter.submitConfiguredJob(spark))
        assert(error.getMessage.contains("Output path is required"))
        assert(!spark.catalog.tableExists("pipeline_no_destination"))
      }
    }
  }

  test("YAML MLlib stages fit estimators and deliver transformed scalar columns") {
    withConfiguredJob(None, pipeline = true) { (spark, output) =>
      val temp = new File(output).toPath.getParent
      val input = temp.resolve("mllib-input")
      val yaml = temp.resolve("pipeline.yaml")
      spark.sql(
        """SELECT 1 AS id, 'b' AS prov, CAST(10.0 AS DOUBLE) AS flux
          |UNION ALL SELECT 2, 'a', CAST(NULL AS DOUBLE)
          |UNION ALL SELECT 3, 'b', CAST(30.0 AS DOUBLE)""".stripMargin)
        .write.parquet(input.toString)
      Files.write(yaml,
        s"""input:
           |  format: parquet
           |  path: "$input"
           |transformation:
           |  stages:
           |    - name: Imputer
           |      params: {inputCols: [flux], outputCols: [flux_filled], strategy: mean}
           |    - name: StringIndexer
           |      params: {inputCol: prov, outputCol: prov_idx, stringOrderType: alphabetAsc}
           |output:
           |  columns: [id, flux_filled, prov_idx]
           |""".stripMargin.getBytes(StandardCharsets.UTF_8))
      spark.conf.set("spark.pista.pipeline.config", yaml.toString)

      SparkSQLSubmitter.submitConfiguredJob(spark)

      val rows = spark.read.parquet(output).collect().sortBy(_.getInt(0))
      assert(rows.map(_.getInt(0)).toSeq == Seq(1, 2, 3))
      assert(rows.map(_.getAs[Double]("flux_filled")).toSeq == Seq(10.0, 20.0, 30.0))
      assert(rows.map(_.getAs[Double]("prov_idx")).toSeq == Seq(1.0, 0.0, 1.0))
    }
  }

  // ==================== Basic SQL Execution ====================

  test("submitSQL should execute a simple SELECT query") {
    resetOutputConfig()
    val sql = "SELECT 1 as id, 'hello' as msg"
    val params = new util.HashMap[String, String]()

    // No exception thrown indicates success.
    SparkSQLSubmitter.submitSQL(sql, params)
  }

  test("submitSQL should execute multi-statement SQL") {
    resetOutputConfig()
    val sql =
      """
        |CREATE TEMPORARY VIEW multi_stmt_test AS SELECT 1 as id, 'Alice' as name;
        |SELECT * FROM multi_stmt_test
        |""".stripMargin

    val params = new util.HashMap[String, String]()
    SparkSQLSubmitter.submitSQL(sql, params)

    // Verify that the view has been created
    val result = SparkSQLSubmitter.sparkSession.sql("SELECT * FROM multi_stmt_test")
    assert(result.count() == 1)
    assert(result.columns.contains("name"))
  }

  test("submitSQL should support DDL statement represents DDL statements.") {
    resetOutputConfig()
    val sql =
      """
        |CREATE TEMPORARY VIEW ddl_test AS
        |SELECT 'test' as value, 42 as number
        |""".stripMargin

    val params = new util.HashMap[String, String]()
    SparkSQLSubmitter.submitSQL(sql, params)

    val result = SparkSQLSubmitter.sparkSession.sql("SELECT * FROM ddl_test")
    assert(result.count() == 1)
  }

  // ==================== Freemarker Template Rendering ====================

  test("submitSQL should support Freemarker template parameter substitution") {
    resetOutputConfig()
    val sql = "SELECT '${name}' as name, ${age} as age"
    val params = new util.HashMap[String, String]()
    params.put("name", "Alice")
    params.put("age", "25")

    SparkSQLSubmitter.submitSQL(sql, params)
  }

  test("submitSQL should support Freemarker condition template") {
    resetOutputConfig()
    val sql =
      """
        |SELECT
        |  'test' as value
        |  <#if filter??>
        |  ,'${filter}' as filter_value
        |  </#if>
        |""".stripMargin

    val params = new util.HashMap[String, String]()
    params.put("filter", "active")

    SparkSQLSubmitter.submitSQL(sql, params)
  }

  // ==================== SELECT OUTPUT QUERY RESULTS ====================

  test("submitSQL should output the results of SELECT statements in JSON format") {
    val spark = SparkSQLSubmitter.sparkSession
    spark.conf.set("spark.pista.output.path", s"file://$outputPath/json_output")
    spark.conf.set("spark.pista.output.format", "json")
    spark.conf.set("spark.pista.output.mode", "overwrite")

    val sql =
      """
        |SELECT 'Alice' as name, 25 as age
        |UNION ALL
        |SELECT 'Bob' as name, 30 as age
        |""".stripMargin

    val params = new util.HashMap[String, String]()
    SparkSQLSubmitter.submitSQL(sql, params)

    val outputDir = new File(s"$outputPath/json_output")
    assert(outputDir.exists(), "JSON output directory should exist")

    val result = spark.read.json(s"file://$outputPath/json_output")
    assert(result.count() == 2)

    resetOutputConfig()
  }

  test("submitSQL should output the results of SELECT statements to CSV format") {
    val spark = SparkSQLSubmitter.sparkSession
    spark.conf.set("spark.pista.output.path", s"file://$outputPath/csv_output")
    spark.conf.set("spark.pista.output.format", "csv")
    spark.conf.set("spark.pista.output.mode", "overwrite")

    val sql = "SELECT 1 as id, 'test' as value"
    val params = new util.HashMap[String, String]()
    SparkSQLSubmitter.submitSQL(sql, params)

    val outputDir = new File(s"$outputPath/csv_output")
    assert(outputDir.exists(), "CSV output directory should exist")

    resetOutputConfig()
  }

  // ==================== Error Strategy ====================

  test("fail-fast strategy should throw an exception when SQL fails SQL throw an exception when failure occurs") {
    resetOutputConfig()
    val spark = SparkSQLSubmitter.sparkSession
    spark.conf.set("spark.pista.errorPolicy", "fail-fast")

    val sql = "SELECT * FROM non_existent_table_xyz"
    val params = new util.HashMap[String, String]()

    assertThrows[Exception] {
      SparkSQLSubmitter.submitSQL(sql, params)
    }
  }

  test("continue-on-error strategy should continue execution on SQL failure") {
    resetOutputConfig()
    val spark = SparkSQLSubmitter.sparkSession
    spark.conf.set("spark.pista.errorPolicy", "continue-on-error")

    // First SQL failed, second one should continue to execute.
    val sql =
      """
        |SELECT * FROM non_existent_table_abc;
        |CREATE TEMPORARY VIEW continue_test AS SELECT 'survived' as status
        |""".stripMargin

    val params = new util.HashMap[String, String]()
    val error = intercept[PistaExecutionException] {
      SparkSQLSubmitter.submitSQL(sql, params)
    }
    assert(error.getErrorClass === "PISTA_SQL_EXECUTION_FAILED")

    val result = spark.sql("SELECT * FROM continue_test")
    assert(result.first().getString(0) == "survived")

    // overwrite default configuration
    spark.conf.set("spark.pista.errorPolicy", "fail-fast")
  }

  test("SELECT Action is successfully triggered Action should execute postActionCallbacks") {
    resetOutputConfig()
    val spark = SparkSQLSubmitter.sparkSession
    CallbackTrackingProcessor.reset()

    spark.conf.set("spark.pista.processor.enabled", "true")
    spark.conf.set("spark.pista.processor.classes", classOf[CallbackTrackingProcessor].getName)

    val sql = "SELECT 1 as id"
    val params = new util.HashMap[String, String]()
    SparkSQLSubmitter.submitSQL(sql, params)

    assert(CallbackTrackingProcessor.processCount.get() == 1)
    assert(CallbackTrackingProcessor.callbackCount.get() == 1)

    resetOutputConfig()
  }

  test("output failure under continue-on-error does not execute postActionCallbacks") {
    resetOutputConfig()
    val spark = SparkSQLSubmitter.sparkSession
    CallbackTrackingProcessor.reset()

    spark.conf.set("spark.pista.processor.enabled", "true")
    spark.conf.set("spark.pista.processor.classes", classOf[CallbackTrackingProcessor].getName)

    spark.conf.set("spark.pista.output.path", "") // Trigger write parameter validation failure
    spark.conf.set("spark.pista.output.format", "parquet")
    spark.conf.set("spark.pista.output.mode", "overwrite")
    spark.conf.set("spark.pista.output.errorPolicy", "continue-on-error")

    val sql = "SELECT 1 as id"
    val params = new util.HashMap[String, String]()
    val error = intercept[PistaExecutionException] {
      SparkSQLSubmitter.submitSQL(sql, params)
    }
    assert(error.getErrorClass === "PISTA_SQL_EXECUTION_FAILED")

    assert(CallbackTrackingProcessor.processCount.get() == 1)
    assert(CallbackTrackingProcessor.callbackCount.get() == 0)

    resetOutputConfig()
  }

  // ==================== Catalyst Catalog Verification ====================

  test("Catalog Installation should allow calling the Network function") {
    resetOutputConfig()
    val sql = "SELECT pista_ip_family('127.0.0.1') AS result"
    val params = new util.HashMap[String, String]()

    SparkSQLSubmitter.submitSQL(sql, params)

    val result = SparkSQLSubmitter.sparkSession.sql(sql)
    assert(result.first().getInt(0) === 4)
  }

  test("Catalog Installation Should Allow Calling JSON Function") {
    resetOutputConfig()
    val sql = "SELECT pista_json_is_valid('{\"valid\":true}') AS result"
    val params = new util.HashMap[String, String]()

    SparkSQLSubmitter.submitSQL(sql, params)

    val result = SparkSQLSubmitter.sparkSession.sql(sql)
    assert(result.first().getBoolean(0) === true)
  }

  // ==================== Parameterized Query ====================

  test("Parameterized queries should correctly pass typed parameters.") {
    resetOutputConfig()
    val spark = SparkSQLSubmitter.sparkSession
    spark.conf.set("spark.pista.parameterized.enabled", "true")

    val sql = "SELECT :name as name, :age as age"
    val params = new util.HashMap[String, String]()
    val typedArgs: Map[String, Any] = Map("name" -> "Alice", "age" -> 25)

    SparkSQLSubmitter.submitSQL(sql, params, typedArgs)
  }

  test("empty typedArgs should take the normal SQL execution path") {
    resetOutputConfig()
    val sql = "SELECT 'normal' as mode"
    val params = new util.HashMap[String, String]()

    // typedArgs is null should not throw an exception
    SparkSQLSubmitter.submitSQL(sql, params, Map.empty)
  }

  // ==================== SQL File Read ====================

  test("submitSQL should correctly handle SQL file content") {
    resetOutputConfig()
    // Create a temporary SQL file.
    val writer = new PrintWriter(new File(sqlFilePath))
    try {
      writer.write("SELECT 'from_file' as source, 100 as value")
    } finally {
      writer.close()
    }

    // Read and execute via SQLTemplateEngine
    import com.pista.spark.util.SQLTemplateEngine
    val sqlContent = SQLTemplateEngine.readSQLFile(sqlFilePath)
    val params = new util.HashMap[String, String]()
    SparkSQLSubmitter.submitSQL(sqlContent, params)
  }

  test("main should execute the entry for a single file via sqlFile_") {
    resetOutputConfig()
    val spark = SparkSQLSubmitter.sparkSession
    val writer = new PrintWriter(new File(sqlFilePath))
    try {
      writer.write("CREATE TEMPORARY VIEW main_entry_test AS SELECT 7 AS id")
    } finally {
      writer.close()
    }

    spark.conf.set("spark.pista.sqlFile_", sqlFilePath)
    try {
      SparkSQLSubmitter.main(Array.empty)
      assert(spark.table("main_entry_test").first().getInt(0) == 7)
    } finally {
      spark.conf.unset("spark.pista.sqlFile_")
      spark.sql("DROP VIEW IF EXISTS main_entry_test")
    }
  }

  test("main should resolve a SQL file distributed through SparkFiles") {
    resetOutputConfig()
    val spark = SparkSQLSubmitter.sparkSession
    val source = Files.createTempFile("pista-spark-files-", ".sql")
    val distributedFileName = source.getFileName.toString
    Files.write(
      source,
      "CREATE TEMPORARY VIEW spark_files_entry_test AS SELECT 11 AS id"
        .getBytes(StandardCharsets.UTF_8))
    spark.sparkContext.addFile(source.toString)

    spark.conf.set("spark.pista.sqlFile_", distributedFileName)
    try {
      SparkSQLSubmitter.main(Array.empty)
      assert(spark.table("spark_files_entry_test").first().getInt(0) == 11)
    } finally {
      spark.conf.unset("spark.pista.sqlFile_")
      spark.sql("DROP VIEW IF EXISTS spark_files_entry_test")
      Files.deleteIfExists(source)
    }
  }

  test("distributed SQL file resolution should reject missing and non-file paths") {
    val missingName = s"missing-${java.util.UUID.randomUUID()}.sql"
    val missingError = intercept[PistaSQLFileException] {
      SparkSQLSubmitter.resolveSQLFilePath(missingName)
    }
    assert(missingError.getErrorClass == "PISTA_INVALID_SQL_FILE")

    val directoryError = intercept[PistaSQLFileException] {
      SparkSQLSubmitter.resolveSQLFilePath(".")
    }
    assert(directoryError.getErrorClass == "PISTA_INVALID_SQL_FILE")

    val unresolvedPathError = intercept[PistaSQLFileException] {
      SparkSQLSubmitter.resolveSQLFilePath("missing/query.sql")
    }
    assert(unresolvedPathError.getErrorClass == "PISTA_INVALID_SQL_FILE")
  }

  // ==================== Complex SQL Scenarios ====================

  test("submitSQL should support CTE (WITH clause) Query occurs.") {
    resetOutputConfig()
    val sql =
      """
        |WITH base AS (
        |  SELECT 1 as id, 'A' as category
        |  UNION ALL
        |  SELECT 2 as id, 'B' as category
        |  UNION ALL
        |  SELECT 3 as id, 'A' as category
        |)
        |SELECT category, count(*) as cnt FROM base GROUP BY category
        |""".stripMargin

    val params = new util.HashMap[String, String]()
    SparkSQLSubmitter.submitSQL(sql, params)
  }

  test("submitSQL should support subqueries") {
    resetOutputConfig()
    val sql =
      """
        |SELECT * FROM (
        |  SELECT 1 as id, 'test' as name
        |  UNION ALL
        |  SELECT 2 as id, 'test2' as name
        |) t WHERE t.id > 1
        |""".stripMargin

    val params = new util.HashMap[String, String]()
    SparkSQLSubmitter.submitSQL(sql, params)
  }

  test("submitSQL should support window functions") {
    resetOutputConfig()
    val sql =
      """
        |SELECT
        |  id,
        |  name,
        |  ROW_NUMBER() OVER (ORDER BY id) as rn
        |FROM (
        |  SELECT 1 as id, 'Alice' as name
        |  UNION ALL
        |  SELECT 2 as id, 'Bob' as name
        |) t
        |""".stripMargin

    val params = new util.HashMap[String, String]()
    SparkSQLSubmitter.submitSQL(sql, params)
  }

  test("metrics.enabled=true Metrics are collected normally without exceptions.") {
    resetOutputConfig()
    val spark = SparkSQLSubmitter.sparkSession
    spark.conf.set("spark.pista.metrics.enabled", "true")

    val sql    = "SELECT 1 as id, 'Alice' as name"
    val params = new util.HashMap[String, String]()
    try SparkSQLSubmitter.submitSQL(sql, params)
    finally resetOutputConfig()
  }

  test("multiple SELECT SQL row SQL trigger independently process and in each SQL statement, the process and callback are triggered independently. callback") {
    resetOutputConfig()
    val spark = SparkSQLSubmitter.sparkSession
    CallbackTrackingProcessor.reset()

    spark.conf.set("spark.pista.processor.enabled", "true")
    spark.conf.set("spark.pista.processor.classes", classOf[CallbackTrackingProcessor].getName)

    val sql    = "SELECT 1 as id;\nSELECT 2 as id"
    val params = new util.HashMap[String, String]()
    SparkSQLSubmitter.submitSQL(sql, params)

    // Two separate SELECT statements operate independently, triggering a process and a callback each.
    assert(CallbackTrackingProcessor.processCount.get() == 2)
    assert(CallbackTrackingProcessor.callbackCount.get() == 2)

    resetOutputConfig()
  }

  // ==================== isSelectQuery Indirect Testing ====================

  test("DDL The statement should not trigger output write.") {
    val spark = SparkSQLSubmitter.sparkSession
    spark.conf.set("spark.pista.output.path", s"file://$outputPath/ddl_no_output")
    spark.conf.set("spark.pista.output.format", "parquet")
    spark.conf.set("spark.pista.output.mode", "overwrite")

    val sql = "CREATE TEMPORARY VIEW no_output_test AS SELECT 1 as id"
    val params = new util.HashMap[String, String]()
    SparkSQLSubmitter.submitSQL(sql, params)

    val outputDir = new File(s"$outputPath/ddl_no_output")
    assert(!outputDir.exists(), "DDL statement should not produce an output file")

    resetOutputConfig()
  }
}
