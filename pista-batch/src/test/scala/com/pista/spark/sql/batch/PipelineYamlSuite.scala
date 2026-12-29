package com.pista.spark.sql.batch

import com.pista.spark.errors.PistaConfigException
import org.scalatest.funsuite.AnyFunSuite

import java.nio.charset.StandardCharsets
import java.nio.file.Files

class PipelineYamlSuite extends AnyFunSuite {
  private def read(yaml: String): PipelineYaml.Parsed = {
    val path = Files.createTempFile("pista-pipeline-test-", ".yaml")
    try {
      Files.write(path, yaml.getBytes(StandardCharsets.UTF_8))
      PipelineYaml.read(path.toFile)
    } finally Files.deleteIfExists(path)
  }

  test("preserves ordered lists and the scalar spelling of provider options and SQL parameters") {
    val parsed = read(
      """input:
        |  format: csv
        |  options: {header: true, "provider.option": 012}
        |transformation:
        |  processors: [first.Processor, second.Processor]
        |output:
        |  format: clickhouse
        |  columns: [second, first]
        |  clickhouse: {host: example.test, "machine.count": 1}
        |params:
        |  date: 2026-01-01
        |  count: {value: 12, type: int}
        |""".stripMargin)

    assert(parsed.settings == Map(
      "spark.pista.pipeline.input.format" -> "csv",
      "spark.pista.pipeline.input.options.header" -> "true",
      "spark.pista.pipeline.input.options.provider.option" -> "012",
      "spark.pista.processor.enabled" -> "true",
      "spark.pista.processor.classes" -> "first.Processor,second.Processor",
      "spark.pista.output.format" -> "clickhouse",
      "spark.pista.pipeline.output.columns" -> "second,first",
      "spark.pista.clickhouse.host" -> "example.test",
      "spark.pista.clickhouse.machine.count" -> "1",
      "spark.pista.params.date" -> "2026-01-01",
      "spark.pista.params.count" -> "12",
      "spark.pista.params.count.type" -> "int"))
    assert(parsed.stages.isEmpty)
  }

  test("parses ordered MLlib stages with typed Spark parameters") {
    val parsed = read(
      """transformation:
        |  processors: [first.Processor]
        |  stages:
        |    - name: Imputer
        |      params:
        |        inputCols: [flux, other]
        |        outputCols: [flux_filled, other_filled]
        |        strategy: mean
        |        missingValue: 0.0
        |    - name: StandardScaler
        |      params: {inputCol: features, outputCol: scaled, withMean: true, withStd: false}
        |    - name: MinMaxScaler
        |      params: {inputCol: scaled, outputCol: minmax, min: 0, max: 1}
        |""".stripMargin)

    assert(parsed.stages == Seq(
      MllibStageSpec("Imputer", Map(
        "inputCols" -> """["flux","other"]""",
        "outputCols" -> """["flux_filled","other_filled"]""",
        "strategy" -> "\"mean\"",
        "missingValue" -> "0.0")),
      MllibStageSpec("StandardScaler", Map(
        "inputCol" -> "\"features\"",
        "outputCol" -> "\"scaled\"",
        "withMean" -> "true",
        "withStd" -> "false")),
      MllibStageSpec("MinMaxScaler", Map(
        "inputCol" -> "\"scaled\"",
        "outputCol" -> "\"minmax\"",
        "min" -> "0",
        "max" -> "1"))))
    assert(parsed.settings("spark.pista.processor.classes") == "first.Processor")
    assert(parsed.settings("spark.pista.processor.enabled") == "true")
  }

  for ((name, yaml, expected) <- Seq(
      ("empty document", "", "mapping"),
      ("duplicate keys", "input: {format: csv, format: parquet}", "unique keys"),
      ("multiple documents", "input: {}\n---\noutput: {}", "one valid YAML document"),
      ("unknown input field", "input: {fomrat: csv}", "known fields under input"),
      ("Spark launch settings", "spark.executor.memory: 8g", "only input"),
      ("invalid column shape", "input: {columns: name}", "non-empty sequence"),
      ("unknown connector setting", "output: {doris: {unknown: 1}}", "declared Pista settings"),
      ("unsupported tag", "params: {value: !custom sensitive-value}", "a scalar value"),
      ("unknown transformation field",
        "transformation: {stages: [{name: Imputer}], extra: 1}",
        "transformation.processors"),
      ("empty MLlib stage list", "transformation: {stages: []}", "non-empty sequence"),
      ("missing MLlib stage name", "transformation: {stages: [{params: {}}]}", "a name under"),
      ("unknown MLlib stage field",
        "transformation: {stages: [{name: Imputer, extra: 1}]}",
        "only name and params"),
      ("invalid MLlib stage params shape",
        "transformation: {stages: [{name: Imputer, params: mean}]}",
        "a mapping for transformation.stages[0].params"),
      ("unsupported MLlib parameter tag",
        "transformation: {stages: [{name: Imputer, params: {strategy: !custom sensitive-value}}]}",
        "a scalar value for transformation.stages[0].params"))) {
    test(s"rejects $name without including YAML values in the error") {
      val error = intercept[PistaConfigException](read(yaml))
      assert(error.getMessage.contains(expected))
      assert(!error.getMessage.contains("sensitive-value"))
    }
  }
}
