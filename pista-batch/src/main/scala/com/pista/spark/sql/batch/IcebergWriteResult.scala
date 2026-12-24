package com.pista.spark.sql.batch

/** Outcome of a completed Iceberg pipeline write and its subsequent snapshot lookup. */
final case class IcebergWriteResult(table: String, writeId: String, snapshot: Either[String, Long]) {
  def snapshotId: Option[Long] = snapshot.toOption
}
