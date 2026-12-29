package com.pista.spark.sql.batch

import com.pista.spark.errors.PistaErrors
import com.pista.spark.sql.conf.{ConfigReader, SubmitterConf}
import com.pista.spark.util.SQLTemplateEngine
import org.apache.spark.SparkFiles
import org.apache.spark.internal.Logging
import org.apache.spark.sql.{DataFrame, SparkSession}

import java.io.File
import java.util

/**
 * Spark SQL Job Submission Entry (Facade)
 *
 * Delegate to three single responsibility components:
 * - [SQLExecutionContext]: Manages context (traceId, UDF, parameter extraction)
 * - [[SQLStatementExecutor]]: SQL Execution + Processor Chain
 * - [OutputRouter]: write batch
 */
object SparkSQLSubmitter extends Logging {
  lazy val sparkSession: SparkSession = SparkSession
    .builder
    .enableHiveSupport
    .getOrCreate

  def main(args: Array[String]): Unit = submitConfiguredJob(sparkSession)

  private[batch] def submitConfiguredJob(spark: SparkSession): Unit =
    withPipelineConfig(spark) { (yamlPipeline, stages) =>
      val ctx = SQLExecutionContext.init(spark)
      if (yamlPipeline || ctx.conf.get(SubmitterConf.PIPELINE_ENABLED)) {
        executePipeline(ctx, PipelineJobSpec.fromConf(ctx.conf, stages))
      } else {
        val path = ctx.conf.require(SubmitterConf.SQL_FILE)
        SQLStatementExecutor.execute(ctx.spark, readSQLFile(path, ctx), ctx.typedArgs, ctx.conf)
      }
    }

  /**
   * Run a configured pipeline against an existing Iceberg table and look up its write snapshot.
   * A lookup failure after execution is represented in the result.
   */
  def submitIcebergPipeline(spark: SparkSession): IcebergWriteResult =
    withPipelineConfig(spark) { (yamlPipeline, stages) =>
      val ctx = SQLExecutionContext.init(spark)
      if (!yamlPipeline && !ctx.conf.get(SubmitterConf.PIPELINE_ENABLED))
        throw PistaErrors.writerValidationError("An Iceberg write result requires pipeline mode")
      val spec = PipelineJobSpec.fromConf(ctx.conf, stages)
      val prepareWrite = IcebergSnapshotWrite.prepare(spec)
      var completedWrite: Option[IcebergSnapshotWrite] = None
      executePipeline(ctx, spec, Some { result =>
        // Earlier SQL statements may have changed the current catalog or namespace.
        val (write, configuredSpec) = prepareWrite(result.sparkSession)
        configuredSpec.write(result)
        completedWrite = Some(write)
      })
      completedWrite.getOrElse {
        throw new IllegalStateException("Pipeline completed without executing its Iceberg write")
      }.resolve(spark)
    }

  private def withPipelineConfig[A](spark: SparkSession)(run: (Boolean, Seq[MllibStageSpec]) => A): A = {
    val conf = ConfigReader(spark)
    conf.get(SubmitterConf.PIPELINE_CONFIG) match {
      case None => run(false, Seq.empty)
      case Some(path) =>
        if (conf.contains(SubmitterConf.PIPELINE_ENABLED) && !conf.get(SubmitterConf.PIPELINE_ENABLED))
          throw PipelineYaml.invalid("requires pipeline.enabled to be true or unset")
        val file = resolveJobFile(path).getOrElse(
          throw PipelineYaml.invalid("a readable local or Spark-distributed YAML file"))
        val parsed = PipelineYaml.read(file)
        val defaults = parsed.settings.filterNot { case (key, _) =>
          conf.getOption(key).isDefined
        }
        // Connectors and processors also read Pista settings from the job's Spark session.
        try {
          defaults.foreach { case (key, value) => spark.conf.set(key, value) }
          run(true, parsed.stages)
        } finally {
          defaults.keys.foreach(spark.conf.unset)
        }
    }
  }

  private def executePipeline(
      ctx: SQLExecutionContext,
      spec: PipelineJobSpec,
      writeOutput: Option[DataFrame => Unit] = None): Unit = {
    val sql = spec.input match {
      case PipelineJobSpec.SqlFile(path) => Some(readSQLFile(path, ctx))
      case _ => None
    }
    SQLStatementExecutor.executePipeline(ctx, spec, sql, writeOutput)
  }

  /** Public API: Independent entry scenario, initialize complete context */
  def submitSQL(sqlContent: String,
                params: util.HashMap[String, String],
                typedArgs: Map[String, Any] = Map.empty): Unit = {
    submitSQLWithSession(sparkSession, sqlContent, params, typedArgs)
  }

  /** Execute SQL using provided session to accommodate tests requiring an independent Catalog. */
  private[batch] def submitSQLWithSession(spark: SparkSession,
                                          sqlContent: String,
                                          params: util.HashMap[String, String]): Unit =
    submitSQLWithSession(spark, sqlContent, params, Map.empty)

  private[batch] def submitSQLWithSession(spark: SparkSession,
                                          sqlContent: String,
                                          params: util.HashMap[String, String],
                                          typedArgs: Map[String, Any]): Unit = {
    val ctx = SQLExecutionContext.initIfNeeded(spark)
    val processedSQL = SQLTemplateEngine.processSQLTemplate(sqlContent, params)
    SQLStatementExecutor.execute(spark, processedSQL, typedArgs, ctx.conf)
  }

  private[batch] def resolveSQLFilePath(sqlFilePath: String): String =
    resolveJobFile(sqlFilePath).map(_.getPath)
      .getOrElse(throw PistaErrors.invalidSqlFileError(sqlFilePath))

  private def resolveJobFile(path: String): Option[File] = {
    val configuredFile = new File(path)
    if (configuredFile.isFile && configuredFile.canRead) {
      Some(configuredFile)
    } else if (isDistributedFileName(path)) {
      val distributedFile = new File(SparkFiles.get(path)).getAbsoluteFile
      if (distributedFile.isFile && distributedFile.canRead)
        Some(distributedFile)
      else
        None
    } else {
      None
    }
  }

  private def isDistributedFileName(path: String): Boolean =
    path.nonEmpty && path != "." && path != ".." &&
      !path.contains('/') && !path.contains('\\')

  private def readSQLFile(sqlFilePath: String, ctx: SQLExecutionContext): String = {
    val resolvedPath = resolveSQLFilePath(sqlFilePath)
    val sqlContent = SQLTemplateEngine.readSQLFile(resolvedPath)
    SQLTemplateEngine.processSQLTemplate(sqlContent, ctx.freemarkerParams)
  }
}
