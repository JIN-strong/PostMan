
package org.stanalysis.core.utils

import org.stanalysis.core.spatialType.GeometryReader
import org.stanalysis.operations.query.join.GeometryQuadSplitter
import org.apache.spark.st_analysis.utils.ScalaSparkTest
import org.locationtech.jts.geom.Coordinate
import org.locationtech.jts.io.WKTReader
import org.scalatest.FunSuite


class GeometryQuadSplitterTest extends FunSuite with ScalaSparkTest {

  test("complex geometry") {
    val wkt: String = readTextResource("/cg/test.wkt")(0)
    val geom = new WKTReader().read(wkt)
    val splitter = new GeometryQuadSplitter(geom, 100)
    val splits = splitter.toArray
    assert(splits.length > 0)
    assert(splits(0) != null)
    // Assert that the point 27o 27' 27" and 27o 27' 27" is in at least one polygon
    val coord = 27.0 + 27.0 /60 + 27.0 / 60 / 60
    val point = geom.getFactory.createPoint(new Coordinate(coord, coord))
    assert(splits.exists(g => g.contains(point)), "Test point 27 27 27 is not in any polygon")
  }

  test("split across the dateline") {
    val geometry = GeometryReader.DefaultGeometryFactory.createPolygon(
      Array(new Coordinate(170, 50), new Coordinate(-170, 60), new Coordinate(-170, 50), new Coordinate(170, 50))
    )
    val split = GeometryQuadSplitter.splitGeometryAcrossDateLine(geometry)
    assertResult(2)(split.getNumGeometries)
    assertResult(9)(split.getNumPoints)
  }
}
