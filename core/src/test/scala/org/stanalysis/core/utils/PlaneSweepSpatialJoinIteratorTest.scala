
package org.stanalysis.core.utils

import org.stanalysis.core.spatialType.{Feature, GeometryReader}
import org.stanalysis.operations.query.join.PlaneSweepSpatialJoinIterator
import org.apache.spark.st_analysis.utils.ScalaSparkTest
import org.locationtech.jts.geom.Envelope
import org.scalatest.FunSuite



class PlaneSweepSpatialJoinIteratorTest extends FunSuite with ScalaSparkTest {

  test("touching geometries") {
    val factory = GeometryReader.DefaultGeometryFactory
    val s1 = Array(
      Feature.create(null, factory.toGeometry(new Envelope(0, 1, 0, 1))),
      Feature.create(null, factory.toGeometry(new Envelope(1, 2, 0, 1)))
    )
    val s2 = Array(
      Feature.create(null, factory.toGeometry(new Envelope(0, 1, 0.5, 1))),
      Feature.create(null, factory.toGeometry(new Envelope(1, 2, 0.5, 1)))
    )
    val joinResults = new PlaneSweepSpatialJoinIterator(s1, s2, null)
    assert(joinResults.size == 4)
  }
}
