
package org.stanalysis.core.sql

import org.apache.spark.sql.udf.UdfRegistrator
import org.apache.spark.sql.udt.{GeometryDataType, UdtRegistrator}
import org.apache.spark.sql.SparkSession
import org.apache.spark.st_analysis.utils.ScalaSparkTest
import org.scalatest.FunSuite



class SpatialUDFTest extends FunSuite with ScalaSparkTest {

  test("various types") {
    val s: SparkSession = sparkSession
    UdtRegistrator.registerAll()
    UdfRegistrator.registerAll(s)
    import s.implicits._
    val wkts = Seq(
      "POINT(0 1)",
      "LINESTRING(0 1, 2 3, 5 5)",
      "POLYGON((0 1, 2 3, 5 5, 0 1))",
    )
    val dataframe = wkts.toDF("wkt")
    val spatialDataframe = dataframe.selectExpr("ST_GeomFromWKT(wkt) AS geom")
    assertResult(1)(spatialDataframe.schema.length)
    assertResult(GeometryDataType)(spatialDataframe.schema(0).dataType)
    spatialDataframe.count() // Execute the UDF

    val spatialAreas = spatialDataframe.selectExpr("ST_Area(geom) AS area")
    spatialAreas.count()
  }
}
