package com.pista.spark.sql.batch

import com.pista.spark.errors.{PistaConfigException, PistaErrors}
import org.apache.spark.internal.Logging
import org.apache.spark.ml.feature.{Imputer, MinMaxScaler, StandardScaler, StringIndexer, VectorAssembler}
import org.apache.spark.ml.linalg.SQLDataTypes
import org.apache.spark.ml.param.{DoubleParam, FloatParam, Param, Params}
import org.apache.spark.ml.{Estimator, PipelineStage, Transformer}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{avg, col, count, isnan, lit, max, min, stddev_samp, when}
import org.apache.spark.sql.types.{DoubleType, NumericType}

import scala.util.control.NonFatal

private[batch] final case class MllibStageSpec(name: String, params: Map[String, String])

private[batch] final class MllibStage(val name: String, private val applyFn: DataFrame => DataFrame) {
  def apply(df: DataFrame): DataFrame = applyFn(df)
}

private[batch] object MllibStages extends Logging {
  private val builders: Map[String, () => Params] = Map(
    "Imputer" -> (() => new Imputer()),
    "StringIndexer" -> (() => new StringIndexer()),
    "VectorAssembler" -> (() => new VectorAssembler()),
    "StandardScaler" -> (() => new StandardScaler()),
    "MinMaxScaler" -> (() => new MinMaxScaler()))

  val supportedOperators: Seq[String] = builders.keys.toSeq.sorted

  private val scalerOperators = Set("StandardScaler", "MinMaxScaler")

  def build(specs: Seq[MllibStageSpec]): Seq[MllibStage] =
    specs.zipWithIndex.map { case (spec, index) => buildStage(spec, index + 1) }

  private def buildStage(spec: MllibStageSpec, stageNumber: Int): MllibStage = {
    val builder = builders.getOrElse(spec.name, throw invalid(stageNumber,
      s"name must be one of ${supportedOperators.mkString(", ")}"))
    val params = builder()
    spec.params.foreach { case (name, json) =>
      val param = try params.getParam(name) catch {
        case NonFatal(_) => throw invalid(stageNumber,
          s"parameter is not defined for ${spec.name}; available parameters: " +
            s"${params.params.map(_.name).sorted.mkString(", ")}")
      }
      val value = try param.jsonDecode(decodeJson(param, json)) catch {
        case NonFatal(_) => throw invalid(stageNumber,
          s"parameter ${param.name} has an invalid value or type")
      }
      try params.set[Any](param, value) catch {
        case NonFatal(_) => throw invalid(stageNumber,
          s"parameter ${param.name} is not valid for ${spec.name}")
      }
    }
    if (spec.name == "StandardScaler" && !spec.params.contains("withMean")) {
      params.asInstanceOf[StandardScaler].setWithMean(true)
    }
    if (spec.name == "MinMaxScaler") {
      val scaler = params.asInstanceOf[MinMaxScaler]
      if (!(scaler.getMin < scaler.getMax))
        throw invalid(stageNumber, "parameter min must be less than max")
    }
    if (scalerOperators.contains(spec.name)) {
      val inputCol = requiredStringParam(params, "inputCol", spec.name, stageNumber)
      val outputCol = requiredStringParam(params, "outputCol", spec.name, stageNumber)
      new MllibStage(spec.name, df =>
        applyScaler(spec.name, params, inputCol, outputCol, stageNumber, df))
    } else {
      val stage = params.asInstanceOf[PipelineStage]
      new MllibStage(spec.name, df => applySparkStage(stage, df, stageNumber))
    }
  }

  def apply(df: DataFrame, stages: Seq[MllibStage]): DataFrame = {
    if (stages.isEmpty) {
      df
    } else {
      logInfo(s"Applying MLlib stages: ${stages.map(_.name).mkString(", ")}")
      stages.foldLeft(df) { (current, stage) => stage(current) }
    }
  }

  private def applySparkStage(stage: PipelineStage, df: DataFrame, stageNumber: Int): DataFrame =
    stage match {
      case transformer: Transformer => transformer.transform(df)
      case estimator: Estimator[_] =>
        val model = estimator.fit(df).asInstanceOf[Transformer]
        model.transform(df)
      case _ => throw invalid(stageNumber, "stage must be a Spark MLlib Transformer or Estimator")
    }

  private def applyScaler(
      operator: String,
      params: Params,
      inputCol: String,
      outputCol: String,
      stageNumber: Int,
      df: DataFrame): DataFrame = {
    val field = df.schema.fields.find(_.name == inputCol).getOrElse(
      throw invalid(stageNumber,
        s"input column for $operator is not present in the input schema"))
    if (df.schema.fieldNames.contains(outputCol))
      throw invalid(stageNumber, "output column already exists in the input schema")
    field.dataType match {
      case _: NumericType =>
        applyScalarScaler(operator, params, inputCol, outputCol, stageNumber, df)
      case dataType if dataType == SQLDataTypes.VectorType =>
        applySparkStage(params.asInstanceOf[PipelineStage], df, stageNumber)
      case _ =>
        throw invalid(stageNumber,
          s"input column for $operator must be numeric or vector")
    }
  }

  private def applyScalarScaler(
      operator: String,
      params: Params,
      inputCol: String,
      outputCol: String,
      stageNumber: Int,
      df: DataFrame): DataFrame = {
    val doubleCol = col(inputCol).cast(DoubleType)
    val nullValue = lit(null).cast(DoubleType)
    params match {
      case scaler: StandardScaler =>
        val stats = df.agg(
          count(col(inputCol)).as("count"),
          avg(doubleCol).as("mean"),
          stddev_samp(doubleCol).as("std")).head()
        if (stats.getLong(0) == 0L) {
          logWarning(s"MLlib stage $stageNumber ($operator) has no non-null values for $inputCol")
          df.withColumn(outputCol, nullValue)
        } else {
          val mean = if (stats.isNullAt(1)) 0.0 else stats.getDouble(1)
          val std = if (stats.isNullAt(2)) 0.0 else stats.getDouble(2)
          val scaled =
            if (scaler.getWithMean && scaler.getWithStd) {
              if (std == 0.0) lit(0.0) else (doubleCol - lit(mean)) / lit(std)
            } else if (scaler.getWithMean) {
              doubleCol - lit(mean)
            } else if (scaler.getWithStd) {
              if (std == 0.0) lit(0.0) else doubleCol / lit(std)
            } else {
              doubleCol
            }
          df.withColumn(outputCol,
            when(col(inputCol).isNull, nullValue).otherwise(scaled))
        }
      case scaler: MinMaxScaler =>
        val finiteCol = when(col(inputCol).isNull, nullValue)
          .when(isnan(doubleCol), nullValue)
          .otherwise(doubleCol)
        val stats = df.agg(
          count(finiteCol).as("count"),
          min(finiteCol).as("min"),
          max(finiteCol).as("max")).head()
        def withScaled(scaled: org.apache.spark.sql.Column): DataFrame =
          df.withColumn(outputCol,
            when(col(inputCol).isNull, nullValue)
              .when(isnan(doubleCol), doubleCol)
              .otherwise(scaled))
        if (stats.getLong(0) == 0L) {
          logWarning(s"MLlib stage $stageNumber ($operator) has no finite values for $inputCol")
          withScaled(nullValue)
        } else {
          val originalMin = stats.getDouble(1)
          val originalMax = stats.getDouble(2)
          val range = originalMax - originalMin
          val scaled =
            if (range != 0.0)
              (doubleCol - lit(originalMin)) *
                lit((scaler.getMax - scaler.getMin) / range) + lit(scaler.getMin)
            else
              lit((scaler.getMin + scaler.getMax) / 2)
          withScaled(scaled)
        }
      case _ => throw invalid(stageNumber, s"$operator is not a supported scaler")
    }
  }

  private def requiredStringParam(
      params: Params,
      name: String,
      operator: String,
      stageNumber: Int): String = {
    val value = try {
      val param = params.getParam(name)
      params.get(param).collect { case text: String if text.trim.nonEmpty => text.trim }
    } catch {
      case NonFatal(_) => None
    }
    value.getOrElse(throw invalid(stageNumber,
      s"parameter $name is required for $operator"))
  }

  private def decodeJson(param: Param[Any], json: String): String = {
    val floating = classOf[DoubleParam].isAssignableFrom(param.getClass) ||
      classOf[FloatParam].isAssignableFrom(param.getClass)
    if (floating && json.matches("-?(0|[1-9][0-9]*)")) json + ".0" else json
  }

  private def invalid(stageNumber: Int, reason: String): PistaConfigException =
    PistaErrors.pipelineMllibInvalidError(stageNumber, reason)
}
