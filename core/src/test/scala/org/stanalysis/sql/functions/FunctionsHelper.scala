
package org.stanalysis.sql.functions

import org.locationtech.jts.geom.{Geometry, GeometryFactory}
import org.locationtech.jts.io.{WKTReader, WKTWriter}

trait FunctionsHelper {
  val geometryFactory = new GeometryFactory()
  val wktReader = new WKTReader(geometryFactory)
  val wktWriter = new WKTWriter()
  def geometryToWkt(geom: Geometry): String = wktWriter.write(geom)

  def readGeometry(wkt: String): Geometry = wktReader.read(wkt)
}
