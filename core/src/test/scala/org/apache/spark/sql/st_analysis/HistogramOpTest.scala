
package org.apache.spark.sql.st_analysis

import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.stanalysis.core.spatialType.{EnvelopeNDLite, Feature, PointND}
import org.stanalysis.core.statistics.{HistogramOP, UniformHistogram}
import org.apache.spark.st_analysis.utils.ScalaSparkTest
import org.locationtech.jts.geom.GeometryFactory
import org.scalatest.FunSuite



class HistogramOpTest extends FunSuite with ScalaSparkTest {
  test("Compute a sparse histogram") {
    val points: SpatialRDD = sparkContext.parallelize(Array(
      Feature.create(null, new PointND(new GeometryFactory, 2, 1.0, 1.0)),
      Feature.create(null, new PointND(new GeometryFactory, 2, 3.0, 3.0))))
    val mbr = points.summary
    val h: UniformHistogram = HistogramOP.computePointHistogramSparse(points, _=>1, mbr, 4)
    assert(2 == h.getNumPartitions(0))
    assert(2 == h.getNumPartitions(1))
    assert(1 == h.getValue(Array[Int](0, 0), Array[Int](1, 1)))
    assert(0 == h.getValue(Array[Int](1, 0), Array[Int](1, 1)))
    assert(2 == h.getValue(Array[Int](0, 0), Array[Int](2, 2)))
  }

  test("Compute a sparse histogram with out-of-bound points") {
    val points: SpatialRDD = sparkContext.parallelize(Array(
      Feature.create(null, new PointND(new GeometryFactory, 2, 1.0, 1.0)),
      Feature.create(null, new PointND(new GeometryFactory, 2, 3.0, 3.0)),
      Feature.create(null, new PointND(new GeometryFactory, 2, 5.0, 5.0)),
    ))
    val mbr = new EnvelopeNDLite(2, 1.0, 1.0, 3.0, 3.0)
    val h: UniformHistogram = HistogramOP.computePointHistogramSparse(points, _=>1, mbr, 4)
    assert(2 == h.getNumPartitions(0))
    assert(2 == h.getNumPartitions(1))
    assert(1 == h.getValue(Array[Int](0, 0), Array[Int](1, 1)))
    assert(0 == h.getValue(Array[Int](1, 0), Array[Int](1, 1)))
    assert(2 == h.getValue(Array[Int](0, 0), Array[Int](2, 2)))
  }
}

