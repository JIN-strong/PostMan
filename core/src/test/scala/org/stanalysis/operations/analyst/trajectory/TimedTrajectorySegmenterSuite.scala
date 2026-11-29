package org.stanalysis.operations.analyst.trajectory

import org.locationtech.jts.geom.{GeometryFactory, Point}
import org.scalatest.FunSuite
import org.stanalysis.operations.analyst.trajectory.TimedTrajectorySegmenter._

import java.sql.Timestamp
import java.time.Instant

class TimedTrajectorySegmenterSuite extends FunSuite {
  private val factory4326 = new GeometryFactory(new org.locationtech.jts.geom.PrecisionModel(), 4326)
  private val factory3857 = new GeometryFactory(new org.locationtech.jts.geom.PrecisionModel(), 3857)

  private def timedPoint(x: Double, y: Double, timeMicros: Long,
                         partition: Int = 0, rowIndex: Long = 0,
                         factory: GeometryFactory = factory4326): TimedPoint =
    TimedPoint(factory.createPoint(new org.locationtech.jts.geom.Coordinate(x, y)),
      timeMicros, partition, rowIndex)

  private def coordinates(line: org.locationtech.jts.geom.LineString): Seq[(Double, Double)] =
    line.getCoordinates.map(c => (c.x, c.y)).toSeq

  test("timestamp values convert to epoch microseconds without timezone drift") {
    val instant = Instant.parse("2024-02-03T04:05:06.123456Z")
    assert(timeMicros(Timestamp.from(instant), "time").contains(instant.toEpochMilli * 1000L + 456L))
    assert(timeMicros(instant, "time").contains(1706933106123456L))
    assert(timeMicros("2024-02-03T12:05:06.123456+08:00", "time").contains(1706933106123456L))
    assert(timeMicros(1706933106123456L, "time").contains(1706933106123456L))
    assert(timeMicros(null, "time").isEmpty)
  }

  test("malformed time values identify the field and value") {
    val failures = Seq[Any]("not-a-time", 1.5, true)
    failures.foreach { value =>
      val error = intercept[IllegalArgumentException] {
        timeMicros(value, "captured_at")
      }
      assert(error.getMessage.contains("captured_at"))
      assert(error.getMessage.contains(value.toString))
    }
  }

  test("segments split only when the gap exceeds the threshold") {
    val slices = segment(Seq(
      timedPoint(0, 0, 1000),
      timedPoint(1, 0, 2000),
      timedPoint(2, 0, 3001),
      timedPoint(3, 0, 4001)), maxGapMicros = 1000)
    assert(slices.map(_.pointCount) == Seq(2, 2))
    assert(slices.map(_.startMicros) == Seq(1000L, 3001L))
    assert(slices.map(_.endMicros) == Seq(2000L, 4001L))
    assert(slices.map(s => coordinates(s.line)) ==
      Seq(Seq((0.0, 0.0), (1.0, 0.0)), Seq((2.0, 0.0), (3.0, 0.0))))
  }

  test("equal timestamps have deterministic partition and row ordering") {
    val slices = segment(Seq(
      timedPoint(9, 0, 1000, partition = 2, rowIndex = 0),
      timedPoint(1, 0, 1000, partition = 0, rowIndex = 1),
      timedPoint(0, 0, 1000, partition = 0, rowIndex = 0),
      timedPoint(2, 0, 1001, partition = 0, rowIndex = 2)), maxGapMicros = 1)
    assert(slices.length == 1)
    assert(coordinates(slices.head.line).map(_._1) == Seq(0.0, 1.0, 9.0, 2.0))
  }

  test("one-point fragments are suppressed and SRIDs remain consistent") {
    assert(segment(Seq(timedPoint(1, 1, 1000)), maxGapMicros = Long.MaxValue).isEmpty)
    val line = segment(Seq(
      timedPoint(1, 1, 1000),
      timedPoint(2, 2, 2000)), maxGapMicros = Long.MaxValue).head.line
    assert(line.getSRID == 4326)

    val error = intercept[IllegalArgumentException] {
      segment(Seq(
        timedPoint(1, 1, 1000),
        timedPoint(2, 2, 2000, factory = factory3857)), maxGapMicros = Long.MaxValue)
    }
    assert(error.getMessage.contains("SRID"))
  }

  test("negative gaps are rejected") {
    intercept[IllegalArgumentException] {
      segment(Seq(timedPoint(1, 1, 1000), timedPoint(2, 2, 2000)), maxGapMicros = -1)
    }
    intercept[IllegalArgumentException] {
      gapMillisToMicros(-1)
    }
    assert(gapMillisToMicros(5) == 5000L)
    assert(gapMillisToMicros(Long.MaxValue) == Long.MaxValue)
  }

  test("output schemas include geometry first and group field only when requested") {
    assert(TimedTrajectory.outputSchema(null, null).fieldNames.toSeq ==
      Seq("g", "segmentIndex", "startTime", "endTime", "pointCount"))
    val grouped = TimedTrajectory.outputSchema("track", org.apache.spark.sql.types.StringType)
    assert(grouped.fieldNames.toSeq ==
      Seq("g", "track", "segmentIndex", "startTime", "endTime", "pointCount"))
    assert(grouped("g").dataType == org.apache.spark.sql.udt.GeometryDataType)
  }
}
