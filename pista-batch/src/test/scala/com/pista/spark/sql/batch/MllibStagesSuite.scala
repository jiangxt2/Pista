package com.pista.spark.sql.batch

import com.pista.spark.errors.PistaConfigException
import com.pista.spark.sql.conf.ConfigReader
import org.apache.spark.ml.linalg.Vector
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.types.DoubleType
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.nio.charset.StandardCharsets
import java.nio.file.Files

class MllibStagesSuite extends AnyFunSuite with BeforeAndAfterAll {
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder()
      .master("local[2]")
      .appName("MllibStagesSuite")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
  }

  test("apply transforms transformers directly and fits estimators on the current input") {
    val input = spark.sql(
      "SELECT 1 AS id, CAST(1.0 AS DOUBLE) AS a, CAST(3.0 AS DOUBLE) AS b " +
        "UNION ALL SELECT 2, CAST(3.0 AS DOUBLE), CAST(5.0 AS DOUBLE)")
    val assembled = MllibStages.apply(input, MllibStages.build(Seq(
      MllibStageSpec("VectorAssembler", Map(
        "inputCols" -> """["a","b"]""",
        "outputCol" -> "\"features\"")))))
    assert(assembled.schema.fieldNames.toSeq == Seq("id", "a", "b", "features"))
    val featureRow = assembled.orderBy("id").collect().head.getAs[Vector]("features")
    assert(featureRow.toArray.toSeq == Seq(1.0, 3.0))

    val scaled = MllibStages.apply(input, MllibStages.build(Seq(
      MllibStageSpec("VectorAssembler", Map(
        "inputCols" -> """["a","b"]""",
        "outputCol" -> "\"features\"")),
      MllibStageSpec("StandardScaler", Map(
        "inputCol" -> "\"features\"",
        "outputCol" -> "\"scaled\"",
        "withMean" -> "true",
        "withStd" -> "true")),
      MllibStageSpec("MinMaxScaler", Map(
        "inputCol" -> "\"scaled\"",
        "outputCol" -> "\"minmax\"",
        "min" -> "0",
        "max" -> "1")))))
    val rows = scaled.orderBy("id").collect()
    def assertVector(rowIndex: Int, expected: Seq[Double]): Unit = {
      val actual = rows(rowIndex).getAs[Vector]("minmax").toArray.toSeq
      assert(actual.zip(expected).forall { case (left, right) => math.abs(left - right) < 1e-9 })
    }
    assertVector(0, Seq(0.0, 0.0))
    assertVector(1, Seq(1.0, 1.0))
  }

  test("MinMaxScaler excludes NaN from bounds and preserves NaN and null outputs") {
    val input = spark.sql(
      "SELECT 1 AS id, CAST(2.0 AS DOUBLE) AS flux " +
        "UNION ALL SELECT 2, CAST(4.0 AS DOUBLE) " +
        "UNION ALL SELECT 3, CAST(6.0 AS DOUBLE) " +
        "UNION ALL SELECT 4, CAST('NaN' AS DOUBLE) " +
        "UNION ALL SELECT 5, CAST(NULL AS DOUBLE)")
    val result = MllibStages.apply(input, MllibStages.build(Seq(
      MllibStageSpec("MinMaxScaler", Map(
        "inputCol" -> "\"flux\"",
        "outputCol" -> "\"flux_mm\"")))))
    val rows = result.orderBy("id").collect()
    assert(rows(0).getAs[Double]("flux_mm") == 0.0)
    assert(rows(1).getAs[Double]("flux_mm") == 0.5)
    assert(rows(2).getAs[Double]("flux_mm") == 1.0)
    assert(java.lang.Double.isNaN(rows(3).getAs[Double]("flux_mm")))
    assert(rows(4).isNullAt(rows(4).fieldIndex("flux_mm")))

    val allNonFinite = spark.sql(
      "SELECT 1 AS id, CAST('NaN' AS DOUBLE) AS flux " +
        "UNION ALL SELECT 2, CAST(NULL AS DOUBLE)")
    val preserved = MllibStages.apply(allNonFinite, MllibStages.build(Seq(
      MllibStageSpec("MinMaxScaler", Map(
        "inputCol" -> "\"flux\"",
        "outputCol" -> "\"flux_mm\"")))))
    val nonFiniteRows = preserved.orderBy("id").collect()
    assert(java.lang.Double.isNaN(nonFiniteRows(0).getAs[Double]("flux_mm")))
    assert(nonFiniteRows(1).isNullAt(nonFiniteRows(1).fieldIndex("flux_mm")))
  }

  test("StandardScaler and MinMaxScaler scale scalar columns in place and preserve nulls") {
    val input = spark.sql(
      "SELECT 1 AS id, CAST(1.0 AS DOUBLE) AS flux " +
        "UNION ALL SELECT 2, CAST(NULL AS DOUBLE) " +
        "UNION ALL SELECT 3, CAST(3.0 AS DOUBLE) " +
        "UNION ALL SELECT 4, CAST(5.0 AS DOUBLE)")

    val standardized = MllibStages.apply(input, MllibStages.build(Seq(
      MllibStageSpec("StandardScaler", Map(
        "inputCol" -> "\"flux\"",
        "outputCol" -> "\"flux_z\"")))))
    assert(standardized.schema("flux_z").dataType == DoubleType)
    val zRows = standardized.orderBy("id").collect()
    assert(zRows(0).getAs[Double]("flux_z") == -1.0)
    assert(zRows(1).isNullAt(zRows(1).fieldIndex("flux_z")))
    assert(zRows(2).getAs[Double]("flux_z") == 0.0)
    assert(zRows(3).getAs[Double]("flux_z") == 1.0)

    val scaleOnly = MllibStages.apply(input, MllibStages.build(Seq(
      MllibStageSpec("StandardScaler", Map(
        "inputCol" -> "\"flux\"",
        "outputCol" -> "\"flux_scale_only\"",
        "withMean" -> "false",
        "withStd" -> "true")))))
    val scaleRows = scaleOnly.orderBy("id").collect()
    assert(scaleRows(0).getAs[Double]("flux_scale_only") == 0.5)
    assert(scaleRows(2).getAs[Double]("flux_scale_only") == 1.5)
    assert(scaleRows(3).getAs[Double]("flux_scale_only") == 2.5)

    val normalized = MllibStages.apply(input, MllibStages.build(Seq(
      MllibStageSpec("MinMaxScaler", Map(
        "inputCol" -> "\"flux\"",
        "outputCol" -> "\"flux_mm\"")))))
    assert(normalized.schema("flux_mm").dataType == DoubleType)
    val mmRows = normalized.orderBy("id").collect()
    assert(mmRows(0).getAs[Double]("flux_mm") == 0.0)
    assert(mmRows(1).isNullAt(mmRows(1).fieldIndex("flux_mm")))
    assert(mmRows(2).getAs[Double]("flux_mm") == 0.5)
    assert(mmRows(3).getAs[Double]("flux_mm") == 1.0)

    val constant = MllibStages.apply(
      spark.sql("SELECT 1 AS id, CAST(7.0 AS DOUBLE) AS flux UNION ALL SELECT 2, CAST(7.0 AS DOUBLE)"),
      MllibStages.build(Seq(MllibStageSpec("MinMaxScaler", Map(
        "inputCol" -> "\"flux\"",
        "outputCol" -> "\"flux_mm\"")))))
    assert(constant.collect().map(_.getAs[Double]("flux_mm")).toSeq == Seq(0.5, 0.5))
  }

  test("scalar scalers reject an existing output column before running") {
    val input = spark.sql(
      "SELECT 1 AS id, CAST(1.0 AS DOUBLE) AS flux, CAST(9.0 AS DOUBLE) AS flux_scaled")
    val existing = intercept[PistaConfigException](MllibStages.apply(input, MllibStages.build(Seq(
      MllibStageSpec("StandardScaler", Map(
        "inputCol" -> "\"flux\"",
        "outputCol" -> "\"flux_scaled\""))))))
    assert(existing.getErrorClass == "PISTA_PIPELINE_MLIB_INVALID")
    assert(existing.getMessage.contains("output column already exists"))

    val sameAsInput = intercept[PistaConfigException](MllibStages.apply(input, MllibStages.build(Seq(
      MllibStageSpec("MinMaxScaler", Map(
        "inputCol" -> "\"flux\"",
        "outputCol" -> "\"flux\""))))))
    assert(sameAsInput.getErrorClass == "PISTA_PIPELINE_MLIB_INVALID")
    assert(sameAsInput.getMessage.contains("output column already exists"))

    val allNull = spark.sql(
      "SELECT 1 AS id, CAST(NULL AS DOUBLE) AS flux, CAST(NULL AS DOUBLE) AS flux_scaled")
    val nullInput = intercept[PistaConfigException](MllibStages.apply(allNull, MllibStages.build(Seq(
      MllibStageSpec("StandardScaler", Map(
        "inputCol" -> "\"flux\"",
        "outputCol" -> "\"flux_scaled\""))))))
    assert(nullInput.getErrorClass == "PISTA_PIPELINE_MLIB_INVALID")
    assert(nullInput.getMessage.contains("output column already exists"))
  }

  test("MinMaxScaler rejects invalid target bounds before SQL execution") {
    val invalid = intercept[PistaConfigException](MllibStages.build(Seq(
      MllibStageSpec("MinMaxScaler", Map(
        "inputCol" -> "\"flux\"",
        "outputCol" -> "\"flux_scaled\"",
        "min" -> "10",
        "max" -> "1")))))
    assert(invalid.getErrorClass == "PISTA_PIPELINE_MLIB_INVALID")
    assert(invalid.getMessage.contains("min must be less than max"))
  }

  test("mean and mode imputation and string index encoding use native parameters") {
    val input = spark.sql(
      "SELECT 1 AS id, CAST(10.0 AS DOUBLE) AS flux, 'b' AS prov " +
        "UNION ALL SELECT 2, CAST(NULL AS DOUBLE), 'a' " +
        "UNION ALL SELECT 3, CAST(20.0 AS DOUBLE), 'b' " +
        "UNION ALL SELECT 4, CAST(20.0 AS DOUBLE), 'b' " +
        "UNION ALL SELECT 5, CAST(30.0 AS DOUBLE), 'b'")
    val stages = MllibStages.build(Seq(
      MllibStageSpec("Imputer", Map(
        "inputCols" -> """["flux"]""",
        "outputCols" -> """["flux_mean"]""",
        "strategy" -> "\"mean\"")),
      MllibStageSpec("Imputer", Map(
        "inputCol" -> "\"flux\"",
        "outputCol" -> "\"flux_mode\"",
        "strategy" -> "\"mode\"")),
      MllibStageSpec("StringIndexer", Map(
        "inputCol" -> "\"prov\"",
        "outputCol" -> "\"prov_idx\"",
        "stringOrderType" -> "\"alphabetAsc\""))))
    val rows = MllibStages.apply(input, stages).orderBy("id").collect()
    assert(rows.map(_.getInt(0)).toSeq == Seq(1, 2, 3, 4, 5))
    assert(rows.map(_.getAs[Double]("flux_mean")).toSeq == Seq(10.0, 20.0, 20.0, 20.0, 30.0))
    assert(rows.map(_.getAs[Double]("flux_mode")).toSeq == Seq(10.0, 20.0, 20.0, 20.0, 30.0))
    assert(rows.map(_.getAs[Double]("prov_idx")).toSeq == Seq(1.0, 0.0, 1.0, 1.0, 1.0))
  }

  test("build rejects unsupported operators and invalid parameters without echoing values") {
    val unknown = intercept[PistaConfigException](
      MllibStages.build(Seq(MllibStageSpec("UnknownOperator", Map.empty))))
    assert(unknown.getErrorClass == "PISTA_PIPELINE_MLIB_INVALID")
    assert(unknown.getMessage.contains("Imputer"))
    assert(!unknown.getMessage.contains("UnknownOperator"))

    val invalid = intercept[PistaConfigException](MllibStages.build(Seq(
      MllibStageSpec("Imputer", Map("strategy" -> "\"sensitive-strategy\"")))))
    assert(invalid.getErrorClass == "PISTA_PIPELINE_MLIB_INVALID")
    assert(invalid.getMessage.contains("strategy"))
    assert(!invalid.getMessage.contains("sensitive-strategy"))

    val unknownParameter = intercept[PistaConfigException](MllibStages.build(Seq(
      MllibStageSpec("Imputer", Map("sensitive-param" -> "\"sensitive-value\"")))))
    assert(unknownParameter.getErrorClass == "PISTA_PIPELINE_MLIB_INVALID")
    assert(!unknownParameter.getMessage.contains("sensitive-param"))
    assert(!unknownParameter.getMessage.contains("sensitive-value"))
  }

  test("pipeline execution applies YAML-configured stages before output delivery") {
    val temp = Files.createTempDirectory("pista-mllib-pipeline")
    val yaml = temp.resolve("pipeline.yaml")
    try {
      Files.write(yaml,
        """input: {sqlFile: job.sql}
          |transformation:
          |  stages:
          |    - name: Imputer
          |      params: {inputCols: [flux], outputCols: [flux_filled], strategy: mean}
          |output:
          |  format: console
          |""".stripMargin.getBytes(StandardCharsets.UTF_8))
      spark.conf.set("spark.pista.pipeline.config", yaml.toString)
      spark.conf.set("spark.pista.sqlFile_", "job.sql")
      spark.conf.set("spark.pista.output.format", "console")
      val parsed = PipelineYaml.read(yaml.toFile)
      val spec = PipelineJobSpec.fromConf(ConfigReader(spark), parsed.stages)
      val ctx = SQLExecutionContext.init(spark)
      var delivered: Option[Seq[Row]] = None
      SQLStatementExecutor.executePipeline(
        ctx,
        spec,
        Some(
          "SELECT 1 AS id, CAST(10.0 AS DOUBLE) AS flux " +
            "UNION ALL SELECT 2, CAST(NULL AS DOUBLE) " +
            "UNION ALL SELECT 3, CAST(30.0 AS DOUBLE)"),
        Some(df => delivered = Some(df.orderBy("id").collect().toSeq)))
      val rows = delivered.getOrElse(fail("pipeline did not deliver an output DataFrame"))
      assert(rows.map(_.getAs[Double]("flux_filled")).toSeq == Seq(10.0, 20.0, 30.0))
    } finally {
      spark.conf.unset("spark.pista.pipeline.config")
      spark.conf.unset("spark.pista.sqlFile_")
      spark.conf.unset("spark.pista.output.format")
      Files.deleteIfExists(yaml)
      Files.deleteIfExists(temp)
    }
  }

  test("invalid MLlib stages fail before SQL with sanitized configuration errors") {
    val temp = Files.createTempDirectory("pista-mllib-validation")
    val script = temp.resolve("job.sql")
    val yaml = temp.resolve("pipeline.yaml")
    try {
      Files.write(script, "SELECT 1 AS id".getBytes(StandardCharsets.UTF_8))
      spark.conf.set("spark.pista.pipeline.enabled", "true")
      spark.conf.set("spark.pista.sqlFile_", script.toString)
      spark.conf.set("spark.pista.output.format", "parquet")
      spark.conf.set("spark.pista.output.mode", "overwrite")
      spark.conf.set("spark.pista.output.path", temp.resolve("unused").toString)
      def submit(yamlText: String): PistaConfigException = {
        Files.write(yaml, yamlText.getBytes(StandardCharsets.UTF_8))
        spark.conf.set("spark.pista.pipeline.config", yaml.toString)
        intercept[PistaConfigException](SparkSQLSubmitter.submitConfiguredJob(spark))
      }

      val unknownOperator = submit(
        """transformation:
          |  stages:
          |    - name: UnknownOperator
          |""".stripMargin)
      assert(unknownOperator.getErrorClass == "PISTA_PIPELINE_MLIB_INVALID")
      assert(unknownOperator.getMessage.contains("Imputer"))

      val invalidParameter = submit(
        """transformation:
          |  stages:
          |    - name: Imputer
          |      params:
          |        inputCols: [id]
          |        outputCols: [id_filled]
          |        strategy: sensitive-strategy
          |""".stripMargin)
      assert(invalidParameter.getErrorClass == "PISTA_PIPELINE_MLIB_INVALID")
      assert(invalidParameter.getMessage.contains("strategy"))
      assert(!invalidParameter.getMessage.contains("sensitive-strategy"))

      val unknownParameter = submit(
        """transformation:
          |  stages:
          |    - name: VectorAssembler
          |      params:
          |        inputCols: [id]
          |        outputCol: features
          |        unknownParam: sensitive-value
          |""".stripMargin)
      assert(unknownParameter.getErrorClass == "PISTA_PIPELINE_MLIB_INVALID")
      assert(!unknownParameter.getMessage.contains("sensitive-value"))

      val invalidBounds = submit(
        """transformation:
          |  stages:
          |    - name: MinMaxScaler
          |      params:
          |        inputCol: id
          |        outputCol: id_scaled
          |        min: 10
          |        max: 1
          |""".stripMargin)
      assert(invalidBounds.getErrorClass == "PISTA_PIPELINE_MLIB_INVALID")
      assert(invalidBounds.getMessage.contains("min must be less than max"))
      assert(!Files.exists(temp.resolve("unused")))
    } finally {
      spark.conf.unset("spark.pista.pipeline.config")
      spark.conf.unset("spark.pista.sqlFile_")
      spark.conf.unset("spark.pista.pipeline.enabled")
      Files.deleteIfExists(script)
      Files.deleteIfExists(yaml)
      Files.deleteIfExists(temp)
    }
  }
}
