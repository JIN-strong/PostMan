
package org.stanalysis.io.formatv2.gpxv2

import org.apache.spark.st_analysis.utils.SpatialTest
import org.scalatest.FunSuite



class GPXSourceTest extends FunSuite with SpatialTest {
  test("schema of a GPX file") {
    val input = locateResource("/io/001005279.gpx")
    val dataframe = sparkSession.read.format("gpx").load(input.getPath)
    val schema = dataframe.schema
    assertResult(8)(schema.size)
  }
}
