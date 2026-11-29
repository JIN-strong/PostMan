
package org.stanalysis.core.statistics

import org.stanalysis.core.spatialType.GeometryReader
import org.stanalysis.core.spatialType.GeometryReader
import org.apache.spark.st_analysis.utils.ScalaSparkTest
import org.locationtech.jts.geom.Coordinate
import org.scalatest.FunSuite



class GeometryToPointsTest extends FunSuite with ScalaSparkTest {

  test("various types") {
    val factory = GeometryReader.DefaultGeometryFactory
    val point = factory.createPoint(new Coordinate(3, 4))
    assert(new GeometryToPoints(point).length == 1)
    val polygon = factory.createPolygon(Array(new Coordinate(3, 4), new Coordinate(4, 6), new Coordinate(4, 0), new Coordinate(3, 4)))
    assert(new GeometryToPoints(polygon).length == 3)
    assert(new GeometryToPoints(factory.createGeometryCollection(Array(point, polygon))).length == 4)
    assert(new GeometryToPoints(factory.createGeometryCollection(Array(point, factory.createEmpty(2), polygon))).length == 4)

  }
}
