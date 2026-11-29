
package org.stanalysis.io.formatv2.gpxv2

import org.apache.spark.sql.udt.GeometryDataType
import org.apache.spark.st_analysis.utils.SpatialTest
import org.scalatest.FunSuite

import java.time.Instant


class GPXReader2Test extends FunSuite with SpatialTest {

  test("ReadSample") {
    val input = getClass.getResourceAsStream("/io/001005279.gpx")
    val gpxReader = new GPXReader2(input, "001005279.gpx")
    try {
      var count = 0
      val schema = GPXReader2.schema
      for (r <- gpxReader) {
        count += 1
        if (count == 1) {
          // Check first record
          assertResult(8)(r.numFields)
          assertResult(188.92)(r.getDouble(schema.fieldIndex("elevation")))
          assertResult("001005279.gpx")(r.getString(schema.fieldIndex("filename")))
          assertResult(0)(r.getInt(schema.fieldIndex("tracknumber")))
          assertResult("Track 0")(r.getString(schema.fieldIndex("trackname")))
          assertResult(0)(r.getInt(schema.fieldIndex("segmentnumber")))
          val expectedTime = Instant.parse("2011-05-08T07:07:20Z").getEpochSecond * 1000000L
          assertResult(expectedTime)(r.getLong(schema.fieldIndex("time")))
        } else if (count == 23) {
          // Last record should not have time but it should still have seven attributes (time will be null)
          assertResult(8)(r.numFields)
          assert(r.isNullAt(schema.fieldIndex("time")))
        }
      }
      assertResult(23)(count)
    } finally {
      gpxReader.close()
    }
  }

  test("ReadMultitrackOneSplit") {
    val input = getClass.getResourceAsStream("/io/multitrack.gpx")
    val gpxReader = new GPXReader2(input, "multitrack.gpx")
    try {
      val schema = GPXReader2.schema
      var pointCount = 0
      var lastTrackNumber = -1
      var trackCount = 0
      var lastSegmentNumber = -1
      var segmentCount = 0
      for (r <- gpxReader) {
        pointCount += 1
        assertResult("Point")(GeometryDataType.getGeometryFromRow(r, 0).getGeometryType)
        val tracknumber = r.getInt(schema.fieldIndex("tracknumber"))
        if (tracknumber != lastTrackNumber) {
          trackCount += 1
          lastTrackNumber = tracknumber
        }
        val segmentnumber = r.getInt(schema.fieldIndex("segmentnumber"))
        if (segmentnumber != lastSegmentNumber) {
          segmentCount += 1
          lastSegmentNumber = segmentnumber
        }
      }
      assertResult(23)(pointCount)
      assertResult(2)(trackCount)
      assertResult(3)(segmentCount)
    } finally {
      gpxReader.close()
    }
  }
}
