package com.pista.spark.sql.batch

import com.pista.spark.errors.PistaErrors
import com.pista.spark.util.LogRedaction
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.EliminateSubqueryAliases
import org.apache.spark.sql.connector.catalog.TableCatalog
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.functions.{col, lit}

import java.util.UUID
import scala.util.control.NonFatal

private[batch] final class IcebergSnapshotWrite private (table: String, writeId: String) {
  def resolve(spark: SparkSession): IcebergWriteResult = {
    val snapshot = try {
      val matches = spark.table(s"$table.snapshots")
        .where(col("summary").getItem(IcebergSnapshotWrite.SummaryKey) === lit(writeId))
        .select("snapshot_id")
        .take(2)
      matches.length match {
        case 1 => Right(matches.head.getLong(0))
        case 0 => Left("No snapshot matched the write ID")
        case _ => Left("Multiple snapshots matched the write ID")
      }
    } catch {
      case NonFatal(error) =>
        Left(s"Snapshot metadata lookup failed (${LogRedaction.exceptionName(error)})")
    }
    IcebergWriteResult(table, writeId, snapshot)
  }
}

private[batch] object IcebergSnapshotWrite {
  private val SummaryKey = "pista.run_id"
  private val WriteOption = s"snapshot-property.$SummaryKey"

  def prepare(spec: PipelineJobSpec): SparkSession => (IcebergSnapshotWrite, PipelineJobSpec) = {
    val target = spec.outputTable.getOrElse(throw tableRequired())
    if (spec.output.options.keysIterator.exists(_.equalsIgnoreCase(WriteOption)))
      throw PistaErrors.writerValidationError(s"$WriteOption is reserved for Iceberg write results")

    spark => configureWrite(spark, spec, target)
  }

  private def configureWrite(
      spark: SparkSession,
      spec: PipelineJobSpec,
      target: String): (IcebergSnapshotWrite, PipelineJobSpec) = {
    val plan = EliminateSubqueryAliases(spark.table(target).queryExecution.analyzed)
    val table = plan match {
      case relation: DataSourceV2Relation
          if "iceberg".equalsIgnoreCase(relation.table.properties().get(TableCatalog.PROP_PROVIDER)) =>
        val catalog = relation.catalog.getOrElse(throw tableRequired())
        val id = relation.identifier.getOrElse(throw tableRequired())
        (Seq(catalog.name()) ++ id.namespace() :+ id.name()).map(quoteIdentifier).mkString(".")
      case _ => throw tableRequired()
    }

    val writeId = UUID.randomUUID().toString
    val output = spec.output.copy(options = spec.output.options + (WriteOption -> writeId))
    new IcebergSnapshotWrite(table, writeId) -> spec.copy(outputTable = Some(table), output = output)
  }

  private def tableRequired() =
    PistaErrors.writerValidationError("An Iceberg write result requires an existing Iceberg catalog table")

  private def quoteIdentifier(part: String): String = "`" + part.replace("`", "``") + "`"
}
