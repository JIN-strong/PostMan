
package org.stanalysis.core.statistics

import org.stanalysis.core.spatialType.{Feature, GeometryReader, IFeature}
import org.apache.spark.rdd.RDD
import org.apache.spark.st_analysis.utils.ScalaSparkTest
import org.locationtech.jts.geom.Coordinate
import org.scalatest.FunSuite



class PointSamplerTest extends FunSuite with ScalaSparkTest {

  test("should not fail with empty partitions") {
    val factory = GeometryReader.DefaultGeometryFactory
    val point = factory.createPoint(new Coordinate(3, 4))
    val features: RDD[IFeature] = sparkContext.parallelize(Seq(Feature.create(null, point)), 4)
    val sample = PointSampler.pointSample(features, 1, 1.0)
    assertResult(2)(sample.length)
    assertResult(1)(sample(0).length)
  }

  test("should not fail with null geometries") {
    val factory = GeometryReader.DefaultGeometryFactory
    val point = factory.createPoint(new Coordinate(3, 4))
    val features: RDD[IFeature] = sparkContext.parallelize(Seq(Feature.create(null, point), Feature.create(null, null)))
    val sample = PointSampler.pointSample(features, 1, 1.0)
    assertResult(2)(sample.length)
    assertResult(1)(sample(0).length)
  }
}
