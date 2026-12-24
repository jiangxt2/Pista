package com.pista.spark.sql.batch.iceberg

import com.pista.spark.errors.PistaWriterException
import com.pista.spark.sql.batch.{IcebergSnapshotWrite, PipelineJobSpec, SparkSQLSubmitter}
import com.pista.spark.sql.conf.{ConfigReader, SubmitterConf}
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.io.File
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.util

/**
 * Native Spark SQL and Iceberg Catalog integration tests.
 *
 * These tests deliberately use Spark SQL and Iceberg's SparkCatalog directly. They do not use a
 * Pista-specific Iceberg writer.
 */
class SparkSQLSubmitterIcebergSuite extends AnyFunSuite with BeforeAndAfterAll {

  private val warehousePath = "/tmp/spark-sql-submitter-iceberg-suite-warehouse"
  @transient private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    deleteDirectory(new File(warehousePath))

    spark = SparkSession.builder()
      .master("local[2]")
      .appName("SparkSQLSubmitterIcebergSuite")
      .enableHiveSupport()
      .getOrCreate()
    spark.conf.set("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
    spark.conf.set("spark.sql.catalog.local.type", "hadoop")
    spark.conf.set("spark.sql.catalog.local.warehouse", warehousePath)
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.db_iceberg_test")
  }

  override def afterAll(): Unit = {
    try if (spark != null) spark.sql("DROP NAMESPACE IF EXISTS local.db_iceberg_test CASCADE")
    finally deleteDirectory(new File(warehousePath))
  }

  private def table(name: String): String = s"local.db_iceberg_test.$name"

  private def dropTable(name: String): Unit =
    spark.sql(s"DROP TABLE IF EXISTS ${table(name)}")

  private def deleteDirectory(dir: File): Unit =
    if (dir.exists()) {
      Option(dir.listFiles()).foreach(_.foreach { file =>
        if (file.isDirectory) deleteDirectory(file) else file.delete()
      })
      dir.delete()
    }

  test("a configured pipeline delivers projected rows to an existing Iceberg table") {
    val target = table("pipeline_output")
    val session = spark.newSession()
    spark.conf.getAll.filter { case (key, _) => key.startsWith("spark.sql.catalog.local") }
      .foreach { case (key, value) => session.conf.set(key, value) }
    val settings = Map(
      "spark.pista.pipeline.enabled" -> "true",
      "spark.pista.pipeline.input.table" -> "pipeline_iceberg_source",
      "spark.pista.pipeline.output.table" -> target,
      "spark.pista.pipeline.output.columns" -> "id")
    val outputMode = "spark.pista.output.mode"
    try {
      session.sql(s"CREATE TABLE $target (id INT) USING iceberg")
      session.sql("CREATE TEMP VIEW pipeline_iceberg_source AS SELECT 2 AS id, 'ignored' AS extra")
      settings.foreach { case (key, value) => session.conf.set(key, value) }

      SparkSQLSubmitter.submitConfiguredJob(session)
      SparkSQLSubmitter.submitConfiguredJob(session)
      assert(session.read.table(target).collect().map(_.getInt(0)).toSeq == Seq(2, 2))

      session.conf.set(outputMode, "overwrite")
      SparkSQLSubmitter.submitConfiguredJob(session)
      assert(session.read.table(target).collect().map(_.getInt(0)).toSeq == Seq(2))
    } finally {
      session.sql(s"DROP TABLE IF EXISTS $target")
    }
  }

  test("SparkSQLSubmitter executes native Iceberg CTAS") {
    val target = table("native_ctas")
    try {
      SparkSQLSubmitter.submitSQLWithSession(
        spark,
        s"CREATE TABLE $target USING iceberg AS SELECT 1 AS id, 'Alice' AS name",
        new util.HashMap[String, String]())

      assert(spark.table(target).collect().length == 1)
      assert(spark.table(target).columns.toSeq == Seq("id", "name"))
    } finally dropTable("native_ctas")
  }

  test("pipeline append and overwrite return their own readable Iceberg snapshots") {
    val name = "`snapshot.result`"
    val target = table(name)
    val session = pipelineSession(target)
    try {
      session.sql(s"CREATE TABLE $target (id INT) USING iceberg")
      session.sql(s"INSERT INTO $target VALUES (1)")
      session.conf.set("spark.pista.output.options.snapshot-property.source", "pista-test")
      val appended = SparkSQLSubmitter.submitIcebergPipeline(session)

      session.conf.set("spark.pista.output.mode", "overwrite")
      val overwritten = SparkSQLSubmitter.submitIcebergPipeline(session)
      assert(appended.table == "`local`.`db_iceberg_test`.`snapshot.result`")
      assert(overwritten.table == appended.table)
      assert(overwritten.writeId != appended.writeId)
      def rowsAt(id: Long): Seq[Int] =
        session.sql(s"SELECT id FROM $target VERSION AS OF $id").collect().map(_.getInt(0)).sorted.toSeq
      val appendId = appended.snapshot.fold(reason => fail(reason), identity)
      val overwriteId = overwritten.snapshot.fold(reason => fail(reason), identity)
      assert(rowsAt(appendId) == Seq(1, 2))
      assert(rowsAt(overwriteId) == Seq(2))
      val properties = session.table(s"$target.snapshots")
        .selectExpr("snapshot_id", "summary['source']").collect()
      assert(properties.exists(row => row.getLong(0) == appendId && row.getString(1) == "pista-test"))
    } finally session.sql(s"DROP TABLE IF EXISTS $target")
  }

  test("snapshot lookup follows the write ID when another writer commits before lookup") {
    val target = table("interleaved_snapshot")
    val session = pipelineSession(target)
    try {
      session.sql(s"CREATE TABLE $target (id INT) USING iceberg")
      val spec = PipelineJobSpec.fromConf(ConfigReader(session))
      val prepare = IcebergSnapshotWrite.prepare(spec)
      val (first, firstSpec) = prepare(session)
      val (second, secondSpec) = prepare(session)
      assert(first.resolve(session).snapshot == Left("No snapshot matched the write ID"))
      firstSpec.write(session.sql("SELECT 1 AS id"))
      secondSpec.write(session.sql("SELECT 2 AS id"))
      val firstId = first.resolve(session).snapshot.fold(reason => fail(reason), identity)
      val secondId = second.resolve(session).snapshot.fold(reason => fail(reason), identity)
      assert(firstId != secondId)
      assert(session.sql(s"SELECT id FROM $target VERSION AS OF $firstId").collect().map(_.getInt(0))
        .toSeq == Seq(1))

      firstSpec.write(session.sql("SELECT 3 AS id"))
      assert(first.resolve(session).snapshot == Left("Multiple snapshots matched the write ID"))
      session.sql(s"DROP TABLE $target")
      assert(first.resolve(session).snapshot.left.toOption.exists(_.startsWith("Snapshot metadata lookup failed")))
    } finally session.sql(s"DROP TABLE IF EXISTS $target")
  }

  test("pipeline SQL resolves an unqualified Iceberg output after switching namespaces") {
    val initialTable = table("namespace_output")
    val targetNamespace = "local.snapshot_target"
    val targetTable = s"$targetNamespace.namespace_output"
    val session = pipelineSession("namespace_output")
    val script = Files.createTempFile("pista-iceberg-namespace-", ".sql")
    try {
      session.sql(s"CREATE NAMESPACE $targetNamespace")
      session.sql(s"CREATE TABLE $initialTable (id INT) USING iceberg")
      session.sql(s"CREATE TABLE $targetTable (id INT) USING iceberg")
      session.conf.unset("spark.pista.pipeline.input.table")
      session.conf.set(SubmitterConf.SQL_FILE.key, script.toString)
      Files.write(script, s"USE $targetNamespace; SELECT 77 AS id".getBytes(UTF_8))

      session.sql("USE local.db_iceberg_test")
      SparkSQLSubmitter.submitConfiguredJob(session)
      assert(session.table(targetTable).count() == 1L)
      assert(session.table(initialTable).count() == 0L)

      session.sql("USE local.db_iceberg_test")
      val result = SparkSQLSubmitter.submitIcebergPipeline(session)
      val snapshotId = result.snapshot.fold(reason => fail(reason), identity)
      assert(result.table == "`local`.`snapshot_target`.`namespace_output`")
      assert(session.table(initialTable).count() == 0L)
      assert(session.sql(s"SELECT id FROM $targetTable VERSION AS OF $snapshotId")
        .collect().map(_.getInt(0)).toSeq == Seq(77, 77))
    } finally {
      Files.deleteIfExists(script)
      session.sql("USE local.db_iceberg_test")
      session.sql(s"DROP TABLE IF EXISTS $initialTable")
      session.sql(s"DROP TABLE IF EXISTS $targetTable")
      session.sql(s"DROP NAMESPACE IF EXISTS $targetNamespace")
    }
  }

  test("the snapshot entry point rejects a reserved option before writing") {
    val target = table("reserved_snapshot_option")
    val session = pipelineSession(target)
    try {
      session.sql(s"CREATE TABLE $target (id INT) USING iceberg")
      session.conf.set("spark.pista.output.options.SNAPSHOT-PROPERTY.PISTA.RUN_ID", "user-option")
      intercept[PistaWriterException] {
        SparkSQLSubmitter.submitIcebergPipeline(session)
      }
      assert(session.table(s"$target.snapshots").count() == 0)
    } finally session.sql(s"DROP TABLE IF EXISTS $target")
  }

  private def pipelineSession(target: String): SparkSession = {
    val session = spark.newSession()
    spark.conf.getAll.filter { case (key, _) => key.startsWith("spark.sql.catalog.local") }
      .foreach { case (key, value) => session.conf.set(key, value) }
    session.sql("CREATE TEMP VIEW pipeline_snapshot_source AS SELECT 2 AS id")
    session.conf.set("spark.pista.pipeline.enabled", "true")
    session.conf.set("spark.pista.pipeline.input.table", "pipeline_snapshot_source")
    session.conf.set("spark.pista.pipeline.output.table", target)
    session
  }

  test("SparkSQLSubmitter executes native Iceberg INSERT INTO") {
    val target = table("native_insert")
    try {
      spark.sql(s"CREATE TABLE $target (id INT, name STRING) USING iceberg")
      SparkSQLSubmitter.submitSQLWithSession(
        spark,
        s"INSERT INTO $target VALUES (1, 'Alice'), (2, 'Bob')",
        new util.HashMap[String, String]())

      assert(spark.table(target).count() == 2L)
    } finally dropTable("native_insert")
  }

  test("SparkSQLSubmitter executes native Iceberg REPLACE TABLE AS SELECT") {
    val source = table("native_replace_source")
    val target = table("native_replace_target")
    try {
      spark.sql(s"CREATE TABLE $source (id INT, name STRING) USING iceberg")
      spark.sql(s"INSERT INTO $source VALUES (1, 'new'), (2, 'data')")
      spark.sql(s"CREATE TABLE $target (id INT, name STRING) USING iceberg")
      spark.sql(s"INSERT INTO $target VALUES (0, 'old')")

      SparkSQLSubmitter.submitSQLWithSession(
        spark,
        s"REPLACE TABLE $target USING iceberg AS SELECT * FROM $source",
        new util.HashMap[String, String]())

      assert(spark.table(target).count() == 2L)
      assert(spark.table(target).collect().map(_.getInt(0)).toSet == Set(1, 2))
    } finally {
      dropTable("native_replace_source")
      dropTable("native_replace_target")
    }
  }

  test("native Iceberg table properties are declared in SQL") {
    val target = table("native_table_properties")
    try {
      spark.sql(
        s"""CREATE TABLE $target (id INT, name STRING) USING iceberg
           |TBLPROPERTIES ('write.format.default' = 'parquet')""".stripMargin)

      val properties = spark.sql(s"SHOW TBLPROPERTIES $target").collect()
        .map(row => row.getString(0) -> row.getString(1)).toMap
      assert(properties.get("write.format.default").contains("parquet"))
    } finally dropTable("native_table_properties")
  }

  test("native Iceberg writes create readable snapshots") {
    val target = table("native_snapshots")
    try {
      spark.sql(s"CREATE TABLE $target (id INT) USING iceberg")
      spark.sql(s"INSERT INTO $target VALUES (1)")

      val snapshots = spark.sql(
        s"SELECT snapshot_id FROM $target.snapshots ORDER BY committed_at DESC")
      assert(snapshots.collect().nonEmpty)
    } finally dropTable("native_snapshots")
  }
}
