package org.stanalysis

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.optimization.SpatialFilterPushDownForGeoParquet
import org.apache.spark.st_analysis.utils.ScalaSparkTest
import org.locationtech.jts.geom.Point
import org.scalatest.FunSuite
import org.stanalysis.io.formatv2.shapefilev2.SpatialFilterPushDownForShapefile

class STAnalysisRegressionSuite extends FunSuite with ScalaSparkTest {
  test("registration makes ST_Point available in Spark SQL") {
    val session = sparkSession.newSession()
    STAnalysis.register(session)

    assertPointQuery(session)
  }

  test("repeated registration adds each spatial optimizer rule once") {
    val session = sparkSession.newSession()
    STAnalysis.register(session)
    STAnalysis.register(session)

    assertSpatialRules(session)
  }

  test("new Spark sessions receive their own functions and optimizer rules") {
    val first = sparkSession.newSession()
    STAnalysis.register(first)

    val second = first.newSession()
    assert(!second.catalog.functionExists("ST_Point"))
    STAnalysis.register(second)

    assertPointQuery(first)
    assertPointQuery(second)
    assertSpatialRules(first)
    assertSpatialRules(second)
  }

  private def assertPointQuery(session: SparkSession): Unit = {
    val point = session.sql("SELECT ST_Point(1.5, -2.25)").head().getAs[Point](0)
    assert(point.getX == 1.5)
    assert(point.getY == -2.25)
  }

  private def assertSpatialRules(session: SparkSession): Unit = {
    val rules = session.experimental.extraOptimizations
    assert(rules.count(_ == SpatialFilterPushDownForShapefile) == 1)
    assert(rules.count(_.isInstanceOf[SpatialFilterPushDownForGeoParquet]) == 1)
  }
}
