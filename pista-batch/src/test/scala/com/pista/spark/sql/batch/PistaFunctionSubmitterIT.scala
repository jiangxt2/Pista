package com.pista.spark.sql.batch

/** Exercises the packaged Catalog through a real Spark 3.5.8 spark-submit process. */
class PistaFunctionSubmitterIT extends BatchSubmitterIT {
  test("Pista assembly installs scalar, aggregate, and table functions") {
    submit(
      """SELECT pista_ip_family('127.0.0.1'),
        |       pista_json_is_valid('{"a":1}'),
        |       pista_vector_inner_product(array(1D, 2D), array(3D, 4D));
        |SELECT pista_roaring64_cardinality(pista_roaring64_build(id))
        |FROM VALUES (3L), (1L), (3L) AS input(id);
        |SELECT value
        |FROM pista_roaring64_explode(
        |  pista_roaring64_from_array(array(3L, 1L)),
        |  10
        |)""".stripMargin,
      Map("spark.pista.output.format" -> "console"))
  }
}
