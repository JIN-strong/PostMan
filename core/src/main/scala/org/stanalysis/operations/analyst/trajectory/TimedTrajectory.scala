package org.stanalysis.operations.analyst.trajectory

import org.apache.spark.sql.types._
import org.apache.spark.sql.udt.GeometryDataType
import org.locationtech.jts.geom.{Coordinate, LineString, Point}
import org.stanalysis.core.spatialType.{Feature, IFeature}
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD

import java.sql.Timestamp
import java.time.{Instant, OffsetDateTime}
import java.time.format.DateTimeParseException
import scala.collection.mutable.ArrayBuffer

private[trajectory] final case class TimedPoint(
    point: Point,
    timeMicros: Long,
    partitionIndex: Int,
    rowIndex: Long)

private[trajectory] final case class TrajectorySlice(
    line: LineString,
    startMicros: Long,
    endMicros: Long,
    pointCount: Int)

private[trajectory] object TimedTrajectorySegmenter {
  def timeMicros(value: Any, field: String): Option[Long] = value match {
    case null => None
    case timestamp: Timestamp => Some(instantToMicros(timestamp.toInstant))
    case instant: Instant => Some(instantToMicros(instant))
    case n: java.lang.Float =>
      throw new IllegalArgumentException(
        s"Epoch time for field '$field' must be an integer, got $n")
    case n: java.lang.Double =>
      throw new IllegalArgumentException(
        s"Epoch time for field '$field' must be an integer, got $n")
    case n: Number => Some(n.longValue())
    case value: String =>
      try Some(instantToMicros(OffsetDateTime.parse(value.trim).toInstant))
      catch {
        case error: DateTimeParseException =>
          throw new IllegalArgumentException(
            s"Invalid ISO-8601 timestamp for field '$field': $value", error)
      }
    case other =>
      throw new IllegalArgumentException(
        s"Expected Timestamp, Instant, epoch microseconds, or ISO-8601 string for field " +
          s"'$field', got ${other.getClass.getName}: $other")
  }

  def segment(points: Iterable[TimedPoint], maxGapMicros: Long): Seq[TrajectorySlice] = {
    require(maxGapMicros >= 0, s"maxGapMicros must be non-negative, got $maxGapMicros")
    val sorted = points.toVector.sortBy(p => (p.timeMicros, p.partitionIndex, p.rowIndex))
    if (sorted.isEmpty) return Seq.empty

    val srid = sorted.head.point.getSRID
    if (sorted.exists(_.point.getSRID != srid))
      throw new IllegalArgumentException(
        s"All points in one trajectory must have the same SRID, found ${sorted.map(_.point.getSRID).distinct.mkString(", ")}")

    val slices = ArrayBuffer.empty[TrajectorySlice]
    val current = ArrayBuffer.empty[TimedPoint]

    def finishCurrent(): Unit = {
      if (current.length >= 2) {
        val coordinates = current.map(p => new Coordinate(p.point.getX, p.point.getY)).toArray
        val line = current.head.point.getFactory.createLineString(coordinates)
        slices.append(TrajectorySlice(line, current.head.timeMicros, current.last.timeMicros, current.length))
      }
      current.clear()
    }

    sorted.foreach { point =>
      if (current.nonEmpty &&
          point.timeMicros - current.last.timeMicros > maxGapMicros) {
        finishCurrent()
      }
      current.append(point)
    }
    finishCurrent()
    slices
  }

  def gapMillisToMicros(maxGapMillis: Long): Long = {
    require(maxGapMillis >= 0, s"maxGapMillis must be non-negative, got $maxGapMillis")
    if (maxGapMillis == Long.MaxValue) Long.MaxValue
    else Math.multiplyExact(maxGapMillis, 1000L)
  }

  private def instantToMicros(instant: Instant): Long =
    Math.addExact(
      Math.multiplyExact(instant.getEpochSecond, 1000000L),
      instant.getNano.toLong / 1000L)
}

object TimedTrajectory {
  private case object NoGroup

  def outputSchema(groupField: String, groupType: DataType): StructType = {
    val groupFields =
      if (groupField == null) Seq.empty
      else Seq(StructField(groupField, groupType))
    StructType(Seq(StructField("g", GeometryDataType)) ++ groupFields ++ Seq(
      StructField("segmentIndex", IntegerType),
      StructField("startTime", TimestampType),
      StructField("endTime", TimestampType),
      StructField("pointCount", IntegerType)))
  }

  def buildTrajectorySegments(points: SpatialRDD, groupField: String, timeField: String,
                              maxGapMillis: Long): SpatialRDD = {
    require(timeField != null && timeField.nonEmpty, "timeField must be specified")
    val maxGapMicros = TimedTrajectorySegmenter.gapMillisToMicros(maxGapMillis)
    val sample = points.take(1)
    if (sample.isEmpty) return points.sparkContext.emptyRDD[IFeature]

    val inputSchema = sample.head.schema
    val timeIndex = inputSchema.fieldIndex(timeField)
    val timeType = inputSchema(timeIndex).dataType
    if (!Seq(TimestampType, LongType, StringType).contains(timeType))
      throw new IllegalArgumentException(
        s"timeField '$timeField' must be TimestampType, LongType, or StringType, got $timeType")
    val groupIndex =
      if (groupField == null) -1
      else inputSchema.fieldIndex(groupField)
    val groupType =
      if (groupIndex < 0) null
      else inputSchema(groupIndex).dataType

    val keyed = points.mapPartitionsWithIndex { (partition, rows) =>
      var rowIndex = 0L
      rows.flatMap { feature =>
        val currentRow = rowIndex
        rowIndex += 1
        val geometry = feature.getGeometry
        if (geometry == null || geometry.isEmpty) {
          Iterator.empty
        } else geometry match {
          case point: Point =>
            val group: Any =
              if (groupIndex < 0) NoGroup
              else if (feature.isNullAt(groupIndex)) null
              else feature.get(groupIndex)
            if (group == null) {
              Iterator.empty
            } else TimedTrajectorySegmenter.timeMicros(
              feature.get(timeIndex), timeField).map { time =>
              (group, TimedPoint(point, time, partition, currentRow))
            }.iterator
          case other =>
            throw new IllegalArgumentException(
              s"Trajectory input for '$timeField' must contain Points, got ${other.getGeometryType}")
        }
      }
    }

    val outputNames = {
      val names = ArrayBuffer.empty[String]
      if (groupField != null) names.append(groupField)
      names.append("segmentIndex", "startTime", "endTime", "pointCount")
      names.toArray
    }
    val outputTypes = {
      val types = ArrayBuffer.empty[DataType]
      if (groupType != null) types.append(groupType)
      types.append(IntegerType, TimestampType, TimestampType, IntegerType)
      types.toArray
    }

    keyed.groupByKey().flatMap { case (group, values) =>
      TimedTrajectorySegmenter.segment(values, maxGapMicros).zipWithIndex.map {
        case (slice, segmentIndex) =>
          val outputValues = ArrayBuffer.empty[Any]
          if (groupType != null) outputValues.append(group)
          outputValues.append(
            segmentIndex,
            microsToTimestamp(slice.startMicros),
            microsToTimestamp(slice.endMicros),
            slice.pointCount)
          Feature.create(slice.line, outputNames, outputTypes, outputValues.toArray)
      }
    }
  }

  private def microsToTimestamp(micros: Long): Timestamp = {
    val seconds = Math.floorDiv(micros, 1000000L)
    val microsOfSecond = Math.floorMod(micros, 1000000L)
    Timestamp.from(Instant.ofEpochSecond(seconds, microsOfSecond * 1000L))
  }
}
