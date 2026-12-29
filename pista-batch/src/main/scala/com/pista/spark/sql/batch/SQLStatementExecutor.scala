package com.pista.spark.sql.batch

import com.pista.spark.errors.{PistaErrors, PistaExecutionException}
import com.pista.spark.sql.conf.{ConfigReader, SubmitterConf}
import com.pista.spark.sql.errors.ErrorPolicyResolver
import com.pista.spark.sql.execution.ExecutionReport
import com.pista.spark.sql.execution.checkpoint.MaterializationManager
import com.pista.spark.sql.execution.processor.{ProcessContext, ProcessorManager}
import com.pista.spark.sql.metrics.processor.DataQualityMetricsProcessor
import com.pista.spark.util.{LogRedaction, SQLTemplateEngine}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.{DataFrame, Dataset, Encoders, Row, SparkSession}
import org.apache.spark.sql.catalyst.analysis.NameParameterizedQuery
import org.apache.spark.sql.catalyst.plans.logical.{Command, V2WriteCommand}
import org.apache.spark.sql.execution.CommandExecutionMode
import org.apache.spark.sql.execution.command.DataWritingCommand
import org.apache.spark.sql.functions.lit
import org.apache.spark.sql.internal.SQLConf

/**
 * Executes split SQL statements with query classification, processors, output routing, error
 * policies, and post-action callbacks.
 *
 * Extracted from SparkSQLSubmitter, responsible for a single task.
 */
object SQLStatementExecutor extends Logging {

  private val SparkJobDescriptionKey = "spark.job.description"
  private final class ContinuedOutputFailure(error: Throwable)
    extends RuntimeException(LogRedaction.exceptionName(error))

  def execute(spark: SparkSession, processedSQL: String, typedArgs: Map[String, Any], conf: ConfigReader): Unit =
    executeSteps(spark, SQLTemplateEngine.splitStatements(processedSQL), conf,
      (sql, _) => spark.sql(sql, typedArgs), None, identity[DataFrame])

  private[batch] def executePipeline(
      ctx: SQLExecutionContext,
      spec: PipelineJobSpec,
      processedSQL: Option[String],
      writeOutput: Option[DataFrame => Unit]): Unit = {
    val (steps, read) = processedSQL match {
      case Some(sql) =>
        val statements = SQLTemplateEngine.splitStatements(sql)
        if (statements.isEmpty) throw PistaErrors.pipelineFinalQueryRequiredError()
        statements -> { (text: String, last: Boolean) =>
          if (last) readFinalQuery(ctx.spark, text, ctx.typedArgs)
          else ctx.spark.sql(text, ctx.typedArgs)
        }
      case None =>
        Array("pipeline data source input") ->
          { (_: String, _: Boolean) => PipelineJobSpec.read(ctx.spark, spec.input) }
    }

    spec.materializePath match {
      case None =>
        executeSteps(ctx.spark, steps, ctx.conf, read, Some(spec), spec.prepareInput, writeOutput)
      case Some(basePath) =>
        val manager = new MaterializationManager(registerCleanupHook = false)
        val prepare = (df: DataFrame) => {
          val prepared = spec.prepareInput(df)
          manager.initialize(ctx.spark, basePath)
          manager.checkpoint(prepared).dataFrame
        }
        try executeSteps(ctx.spark, steps, ctx.conf, read, Some(spec), prepare, writeOutput)
        finally manager.cleanup()
    }
  }

  private def executeSteps(
      spark: SparkSession,
      steps: Array[String],
      conf: ConfigReader,
      read: (String, Boolean) => DataFrame,
      pipeline: Option[PipelineJobSpec],
      prepare: DataFrame => DataFrame,
      writeOutput: Option[DataFrame => Unit] = None): Unit = {
    val write: DataFrame => Unit = pipeline match {
      case Some(spec) => writeOutput.getOrElse(spec.write _)
      case None =>
        val output = OutputRouter.extractOutputConfig(conf)
        df => OutputRouter.write(df, output)
    }

    // Initialize error strategy and execution report
    val policyResolver = new ErrorPolicyResolver(spark)
    val sqlPolicy = policyResolver.sqlErrorPolicy
    val report = new ExecutionReport()

    // Load custom processor (only when enabled)
    val processors = ProcessorManager.loadProcessors(spark, conf)

    // Data quality metrics collection automatic injection (enabled together with metrics.enabled)
    val metricsEnabled = conf.get(SubmitterConf.METRICS_ENABLED)
    val metricsProcessors = if (metricsEnabled) Seq(new DataQualityMetricsProcessor()) else Seq.empty
    // DataQualityMetricsProcessor is controlled by metrics.enabled; ignore manual duplicates either way.
    val dqClassName = classOf[DataQualityMetricsProcessor].getName
    val configuredDqProcessors = processors.filter(_.getClass.getName == dqClassName)
    val dedupedProcessors = processors.filterNot(_.getClass.getName == dqClassName)
    if (configuredDqProcessors.nonEmpty) {
      if (metricsEnabled)
        logWarning(
          "Ignoring the manually configured DataQualityMetricsProcessor because " +
            "metrics.enabled already injects it")
      else
        logWarning(
          "Ignoring the manually configured DataQualityMetricsProcessor because " +
            "metrics.enabled is false")
    }
    val processorConfig =
      if (dedupedProcessors.nonEmpty) Some(ProcessorManager.extractConfig(spark, conf)) else None
    val legacyProcessors = metricsProcessors ++ dedupedProcessors

    for ((sqlContent, index) <- steps.iterator.zipWithIndex) {
      val startTime = System.currentTimeMillis()
      val previousJobDescription =
        spark.sparkContext.getLocalProperty(SparkJobDescriptionKey)
      val sqlFingerprint = LogRedaction.fingerprint(sqlContent)
      spark.sparkContext.setLocalProperty(
        SparkJobDescriptionKey,
        s"pista-sql-${index + 1}-$sqlFingerprint")
      var selectContext: Option[ProcessContext] = None
      // actionTriggered becomes true only after the output action completes.
      // If write fails before an Action is triggered and is caught by outputPolicy=continue, keep it as false,
      // Post-processed callback does not execute to avoid permanent blocking of observation.get.
      var actionTriggered = false

      /* SQL execution phase: exception strategy proceeds to sqlPolicy */
      val sqlOk = try {
        logInfo(
          s"Execute statement [${index + 1}/${steps.length}], fingerprint=$sqlFingerprint")

        val finalQuery = pipeline.isDefined && index == steps.length - 1
        var result = read(sqlContent, finalQuery)
        val query = finalQuery || isSelectQuery(result)

        if (query && (pipeline.isEmpty || finalQuery)) {
          result = prepare(result)
          // Create a separate context for each SQL, isolating postActionCallbacks and sqlName.
          val context = ProcessContext(
            sparkSession = spark,
            config = processorConfig.getOrElse(Map.empty),
            sqlName = s"sql_${index + 1}"
          )
          selectContext = Some(context)
          pipeline match {
            case Some(spec) =>
              if (dedupedProcessors.nonEmpty)
                result = ProcessorManager.executeChain(result, dedupedProcessors, context)
              result = spec.applyMllibStages(result)
              result = spec.projectOutput(result)
              if (metricsProcessors.nonEmpty)
                result = ProcessorManager.executeChain(result, metricsProcessors, context)
            case None =>
              if (legacyProcessors.nonEmpty)
                result = ProcessorManager.executeChain(result, legacyProcessors, context)
          }

          // outputPolicy handles it: set actionTriggered=true only upon successful write.
          try {
            write(result)
            actionTriggered = true
          } catch {
            case e: Exception =>
              logError(
                s"Output write failed with ${LogRedaction.exceptionName(e)}",
                LogRedaction.sanitizedThrowable(e))
              if (policyResolver.outputErrorPolicy.shouldFailFast)
                throw LogRedaction.sanitizedThrowable(e)
              else {
                logWarning(
                  "Output error policy is continue-on-error; remaining statements will run, " +
                    "but the job outcome will be failed")
                throw new ContinuedOutputFailure(e)
              }
              // actionTriggered set to false, callback not executed
          }
        } else if (!query) {
          // INSERT/DDL: Do not pass through the Processor pipeline
          // INSERT metrics are collected by the observation path; DDL has no rows to validate.
          val rows = result.collect()
          if (rows.nonEmpty)
            logInfo(s"Command completed with ${rows.length} result row(s)")
          else
            logInfo("Command completed (no result rows)")
        }

        val duration = System.currentTimeMillis() - startTime
        report.addSuccess(index + 1, sqlContent, duration)
        logInfo(s"SQL [${index + 1}] executed successfully in ${duration}ms")
        true
      } catch {
        case e: ContinuedOutputFailure =>
          val duration = System.currentTimeMillis() - startTime
          report.addFailure(index + 1, sqlContent, e, duration)
          false
        case e: Throwable =>
          val duration = System.currentTimeMillis() - startTime
          report.addFailure(index + 1, sqlContent, e, duration)
          val safeError = e match {
            case error: PistaExecutionException
                if error.getErrorClass == "PISTA_PIPELINE_FINAL_QUERY_REQUIRED" => error
            case _ => LogRedaction.sanitizedThrowable(e)
          }
          logError(
            s"SQL [${index + 1}] failed with ${LogRedaction.exceptionName(e)}",
            safeError)

          if (sqlPolicy.shouldFailFast) {
            logError("Error policy is fail-fast, stopping execution")
            throw safeError
          } else {
            logWarning(s"Error policy is continue-on-error, skipping failed SQL and continuing")
            false
          }
      } finally {
        spark.sparkContext.setLocalProperty(SparkJobDescriptionKey, previousJobDescription)
      }

      // ── Post-processing callback stage: triggered after SQL succeeds and Action completes, independent of processorErrorPolicy ──
      // This block is outside the SQL-policy catch so processor fail-fast remains independent.
      if (sqlOk && actionTriggered)
        selectContext.foreach { context =>
          if (context.postActionCallbacks.nonEmpty) {
            val processorPolicy = policyResolver.processorErrorPolicy
            context.postActionCallbacks.foreach { cb =>
              try cb()
              catch {
                case e: Throwable =>
                  logError(
                    s"[sql_${index + 1}] post-action callback failed with " +
                      LogRedaction.exceptionName(e),
                    LogRedaction.sanitizedThrowable(e))
                  if (processorPolicy.shouldFailFast)
                    throw LogRedaction.sanitizedThrowable(e)
                  else {
                    logWarning(
                      "Processor error policy is continue-on-error; skipping callback failure")
                    report.replaceWithFailure(
                      index + 1,
                      sqlContent,
                      e,
                      System.currentTimeMillis() - startTime)
                  }
              }
            }
          }
        }
    }

    // Output a report
    if (report.hasFailures) {
      logWarning(report.formatReport)
      throw PistaErrors.sqlExecutionFailedError(report.failureCount, report.totalCount)
    } else {
      logInfo(s"All ${report.totalCount} SQL statements executed successfully")
    }
  }

  private def readFinalQuery(
      spark: SparkSession,
      sql: String,
      typedArgs: Map[String, Any]): DataFrame = {
    val session = spark.sessionState
    val parsed = SQLConf.withExistingConf(session.conf)(session.sqlParser.parsePlan(sql))
    val bound = if (typedArgs.isEmpty) parsed
    else NameParameterizedQuery(parsed, typedArgs.map { case (name, value) => name -> lit(value).expr })

    // SparkSession.sql eagerly runs commands. Analyze without executing them before creating a Dataset.
    val plan = session.executePlan(bound, CommandExecutionMode.SKIP).analyzed
    val commands = plan.collectWithSubqueries {
      case _: Command | _: DataWritingCommand | _: V2WriteCommand => ()
    }
    if (commands.nonEmpty || plan.output.isEmpty)
      throw PistaErrors.pipelineFinalQueryRequiredError()

    new Dataset[Row](spark, plan, Encoders.row(plan.schema))
  }

  // ========== Determine Query Type ==========

  private[batch] def isSelectQuery(df: DataFrame): Boolean = {
    try {
      // Use analyzed plan to determine (INSERT is parsed as DataWritingCommand/V2WriteCommand during the analyzed phase)
      val analyzedPlan = df.queryExecution.analyzed

      // Determine if it is an INSERT (V1 or V2)
      val isInsert = analyzedPlan match {
        case _: DataWritingCommand => true  // V1: INSERT INTO/OVERWRITE
        case _: V2WriteCommand => true      // V2: AppendData/OverwriteByExpression/OverwritePartitionsDynamic
        case _ => false
      }

      // Determine if it is another Command (DDL/DML)
      val isOtherCommand = !isInsert && analyzedPlan.isInstanceOf[Command]

      // Check for a valid schema
      val hasValidSchema = df.schema.nonEmpty

      // Three-Class Logic:
      // - INSERT → false (utilizing observe for collection, not passing through Processor)
      // - Other Command (DDL) → false (No Data, Not Applicable for Quality Check)
      // - Other (SELECT) → true (Proceed to Processor Chain)
      val isQuery = !isInsert && !isOtherCommand && hasValidSchema

      if (isInsert)
        logInfo(s"Detected INSERT statement (observe will collect metrics)")
      else if (isOtherCommand)
        logInfo(s"Detected DDL/Command statement (no metrics)")
      else
        logInfo(s"Detected SELECT query (processor chain will apply)")

      isQuery
    } catch {
      case e: Exception =>
        logWarning(
          s"Failed to determine query type with ${LogRedaction.exceptionName(e)}")
        false
    }
  }

}
