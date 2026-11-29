package org.stanalysis.operations.analyst.trajectory

import org.apache.spark.SparkException
import org.apache.spark.sql.Row
import org.apache.spark.sql.types._
import org.apache.spark.sql.udt.{GeometryDataType, UdtRegistrator}
import org.apache.spark.st_analysis.utils.ScalaSparkTest
import org.locationtech.jts.geom.{GeometryFactory, Point}
import org.locationtech.jts.io.WKTReader
import org.scalatest.FunSuite
import org.stanalysis._
import org.stanalysis.core.spatialType.{EmptyGeometry, Feature, IFeature}

import java.sql.Timestamp
import java.time.Instant

class TimedTrajectoryRegressionSuite extends FunSuite with ScalaSparkTest {
  private val factory = new GeometryFactory(new org.locationtech.jts.geom.PrecisionModel(), 4326)
  private val schema = StructType(Seq(
    StructField("track", StringType),
    StructField("ts", TimestampType),
    StructField("g", GeometryDataType)))

  private def timestamp(micros: Long): Timestamp =
    Timestamp.from(Instant.ofEpochSecond(Math.floorDiv(micros, 1000000L),
      Math.floorMod(micros, 1000000L) * 1000L))

  private def feature(track: String, timeMicros: Long, x: Double, y: Double): IFeature =
    new Feature(Array[Any](track, timestamp(timeMicros), factory.createPoint(
      new org.locationtech.jts.geom.Coordinate(x, y))), schema)

  private def records(rows: IFeature*): org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD =
    sparkContext.parallelize(rows, 3)

  test("groups sort by time and split at gaps without collecting to the driver") {
    val input = records(
      feature("A", 4000000, 4, 0),
      feature("B", 500000, 1, 10),
      feature("A", 1000000, 1, 0),
      feature("A", 3000000, 3, 0),
      feature("B", 0, 0, 10),
      feature("A", 0, 0, 0))
    val result = input.buildTrajectorySegments("track", "ts", maxGapMillis = 1000)
      .collect().sortBy(r => (r.getString(1), r.getInt(2)))

    assert(result.length == 3)
    assert(result.map(r => (r.getString(1), r.getInt(2), r.getInt(5))) ==
      Seq(("A", 0, 2), ("A", 1, 2), ("B", 0, 2)))
    assert(result.head.getGeometry.toText == "LINESTRING (0 0, 1 0)")
    assert(result(1).getGeometry.toText == "LINESTRING (3 0, 4 0)")
    assert(result(2).getGeometry.toText == "LINESTRING (0 10, 1 10)")
    assert(result.head.getTimestamp(3).getTime == 0)
    assert(result.head.getTimestamp(4).getTime == 1000)
  }

  test("a null group field builds one trajectory and single points are suppressed") {
    val all = records(
      feature("A", 0, 0, 0),
      feature("B", 1000, 1, 0),
      feature("C", 2000, 2, 0)).buildTrajectorySegments(null, "ts", maxGapMillis = 1000)
      .collect()
    assert(all.length == 1)
    assert(all.head.getGeometry.toText == "LINESTRING (0 0, 1 0, 2 0)")
    assert(all.head.schema.fieldNames.toSeq ==
      Seq("g", "segmentIndex", "startTime", "endTime", "pointCount"))

    val singleton = records(feature("A", 0, 0, 0))
      .buildTrajectorySegments("track", "ts")
    assert(singleton.isEmpty())
  }

  test("null times and empty geometries are skipped while non-points fail clearly") {
    val nullTime = new Feature(Array[Any]("A", null, factory.createPoint(
      new org.locationtech.jts.geom.Coordinate(9, 9))), schema)
    val empty = new Feature(Array[Any]("A", timestamp(1000), EmptyGeometry.instance), schema)
    val result = records(feature("A", 0, 0, 0), nullTime, empty,
      feature("A", 2000, 2, 0)).buildTrajectorySegments("track", "ts").collect()
    assert(result.length == 1)
    assert(result.head.getGeometry.toText == "LINESTRING (0 0, 2 0)")

    val lineSchema = StructType(Seq(
      StructField("track", StringType),
      StructField("ts", TimestampType),
      StructField("g", GeometryDataType)))
    val line = new Feature(Array[Any]("A", timestamp(1000),
      new WKTReader().read("LINESTRING (0 0, 1 1)")), lineSchema)
    val error = intercept[SparkException] {
      records(line).buildTrajectorySegments("track", "ts").collect()
    }
    val causes = Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null)
    assert(causes.exists(_.getMessage.contains("must contain Points")))
  }

  test("empty input and DataFrame schema remain usable") {
    val empty = sparkContext.emptyRDD[IFeature]
    assert(empty.buildTrajectorySegments("track", "ts").isEmpty())

    UdtRegistrator.registerAll()
    val session = sparkSession.newSession()
    val frame = session.createDataFrame(sparkContext.parallelize(Seq(
      Row("A", timestamp(0), factory.createPoint(new org.locationtech.jts.geom.Coordinate(0, 0))),
      Row("A", timestamp(1000), factory.createPoint(new org.locationtech.jts.geom.Coordinate(1, 0)))
    ), 2), schema)
    val segments = frame.trajectorySegments("track", "ts", maxGapMillis = 1000)
    assert(segments.schema == TimedTrajectory.outputSchema("track", StringType))
    assert(segments.sparkSession eq session)
    assert(segments.count() == 1)

    val noGroup = frame.trajectorySegments(null, "ts")
    assert(noGroup.schema == TimedTrajectory.outputSchema(null, null))
    assert(noGroup.count() == 1)
  }
}
