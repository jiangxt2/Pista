package com.pista.spark.sql.batch

import com.pista.spark.errors.PistaErrors
import com.pista.spark.sql.conf.{ConfigEntryWithDefault, ConfigReader, CoreConf, OptionalConfigEntry, SubmitterConf}
import com.pista.spark.sql.execution.datasources.reader.{InputConfig, ReaderRegistry}
import com.pista.spark.sql.execution.datasources.writer.OutputConfig
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.StructType

private[batch] final case class PipelineJobSpec(
    input: PipelineJobSpec.Input,
    filter: Option[String],
    inputColumns: Seq[String],
    outputColumns: Seq[String],
    outputTable: Option[String],
    output: OutputConfig,
    materializePath: Option[String],
    mllibStages: Seq[MllibStage]) {

  def prepareInput(df: DataFrame): DataFrame =
    PipelineJobSpec.project(filter.fold(df)(df.filter), inputColumns)

  def applyMllibStages(df: DataFrame): DataFrame =
    MllibStages.apply(df, mllibStages)

  def projectOutput(df: DataFrame): DataFrame =
    PipelineJobSpec.project(df, outputColumns)

  def write(df: DataFrame): Unit = {
    val result = projectOutput(df)
    outputTable match {
      case Some(table) => OutputRouter.writeTable(result, table, output)
      case None => OutputRouter.write(result, output)
    }
  }
}

private[batch] object PipelineJobSpec {
  import CoreConf.Pipeline._

  sealed trait Input
  final case class SqlFile(path: String) extends Input
  final case class CatalogTable(name: String) extends Input
  final case class DataSource(config: InputConfig) extends Input

  def fromConf(
      conf: ConfigReader,
      mllibStageSpecs: Seq[MllibStageSpec] = Seq.empty): PipelineJobSpec = {
    def setting(entry: OptionalConfigEntry[String]): Option[String] =
      conf.get(entry).map { value =>
        if (value.trim.isEmpty)
          throw PistaErrors.invalidConfigValueError(entry.key, "", "a non-empty value")
        value
      }

    def columns(entry: ConfigEntryWithDefault[Seq[String]]): Seq[String] =
      conf.getOption(entry.key).fold(conf.get(entry)) { value =>
        val names = value.split(",", -1).iterator.map(_.trim).toVector
        if (names.exists(_.isEmpty))
          throw PistaErrors.invalidConfigValueError(
            entry.key, "<set>", "a comma-separated list of non-empty column names")
        names
      }

    val file = setting(SubmitterConf.SQL_FILE)
    val table = setting(inputTable)
    val format = setting(inputFormat)
    val path = setting(inputPath)
    val schema = setting(inputSchema)
    val options = conf.getAllWithPrefix(inputOptionsPrefix)

    val input = (file, table, format) match {
      case (Some(value), None, None) if path.isEmpty && schema.isEmpty && options.isEmpty =>
        SqlFile(value)
      case (None, Some(value), None) if path.isEmpty && schema.isEmpty && options.isEmpty =>
        CatalogTable(value)
      case (None, None, Some(value)) =>
        DataSource(InputConfig(
          enabled = true, path = path, format = value, schema = schema.map(StructType.fromDDL),
          options = options))
      case _ =>
        throw PistaErrors.invalidConfigValueError(
          SubmitterConf.PIPELINE_ENABLED.key, "true",
          s"exactly one of ${SubmitterConf.SQL_FILE.key}, ${inputTable.key}, or ${inputFormat.key}; " +
            "data source path, schema, and options require a format")
    }

    val targetTable = setting(outputTable)
    val configuredOutput = OutputRouter.extractOutputConfig(conf)
    val output = if (targetTable.isEmpty) {
      OutputRouter.validateFileOutput(configuredOutput)
      configuredOutput
    } else {
      if (conf.contains(SubmitterConf.OUTPUT_FORMAT) || configuredOutput.path.nonEmpty ||
          configuredOutput.partitionBy.nonEmpty)
        throw PistaErrors.invalidConfigValueError(
          outputTable.key, "<set>", "a table output without output.format, output.path or output.partitionBy")
      val mode = if (conf.contains(SubmitterConf.OUTPUT_MODE)) configuredOutput.mode else "append"
      if (!Set("append", "overwrite").contains(mode.toLowerCase(java.util.Locale.ROOT)))
        throw PistaErrors.invalidConfigValueError(
          SubmitterConf.OUTPUT_MODE.key, mode, "append or overwrite for an existing table")
      configuredOutput.copy(mode = mode)
    }

    PipelineJobSpec(input, setting(inputFilter), columns(inputColumns), columns(outputColumns),
      targetTable, output, setting(materializePath), MllibStages.build(mllibStageSpecs))
  }

  def read(spark: SparkSession, input: Input): DataFrame = input match {
    case CatalogTable(name) => spark.table(name)
    case DataSource(config) if ReaderRegistry.isSupported(config.format) =>
      ReaderRegistry.read(spark, config)
    case DataSource(config) =>
      val reader = spark.read.format(config.format).options(config.options)
      config.schema.foreach(reader.schema)
      config.path.fold(reader.load())(reader.load(_))
    case _: SqlFile =>
      throw new IllegalArgumentException("SQL file input must use the SQL statement executor.")
  }

  private def project(df: DataFrame, columns: Seq[String]): DataFrame =
    if (columns.isEmpty) df
    else df.select(columns.map(name => col(s"`${name.replace("`", "``")}`")): _*)
}
