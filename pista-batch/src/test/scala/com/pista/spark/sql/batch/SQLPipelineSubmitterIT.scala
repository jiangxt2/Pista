package com.pista.spark.sql.batch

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
}
