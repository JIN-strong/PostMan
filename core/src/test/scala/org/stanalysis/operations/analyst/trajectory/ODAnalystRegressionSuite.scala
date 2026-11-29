package org.stanalysis.operations.analyst.trajectory

import org.apache.spark.SparkException
import org.apache.spark.sql.types._
import org.apache.spark.sql.udt.GeometryDataType
import org.apache.spark.st_analysis.utils.ScalaSparkTest
import org.locationtech.jts.geom.{Envelope, Geometry, GeometryFactory}
import org.locationtech.jts.io.WKTReader
import org.scalatest.FunSuite
import org.stanalysis.core.spatialType.{Feature, IFeature}
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD

class ODAnalystRegressionSuite extends FunSuite with ScalaSparkTest {
  import ODAnalystStatisticalType._

  private val factory = new GeometryFactory
  private val ranges = (factory.toGeometry(new Envelope(0, 2, 0, 2)),
    factory.toGeometry(new Envelope(3, 5, 3, 5)))
  private val line = new WKTReader().read("LINESTRING (1 1, 4 4)")
  private val attributes = Array("fare", "duration")
  private val stats = Array(MIN, MAX, RECORDCOUNT, SUM, AVERAGE, VARIANCE, STDDEVIATION)

  private def feature(fare: Any, duration: Any, geometry: Geometry = line): IFeature = {
    def fieldType(value: Any): DataType = value match {
      case _: Int => IntegerType
      case _: Double => DoubleType
      case _: Boolean => BooleanType
      case _ => StringType
    }
    new Feature(Array(geometry, fare, duration), StructType(Seq(
      StructField("geometry", GeometryDataType), StructField("fare", fieldType(fare)),
      StructField("duration", fieldType(duration)))))
  }

  private def records(rows: IFeature*): SpatialRDD = sparkContext.parallelize(rows, 3)

  private def assertMatrix(actual: Array[Array[Double]], expected: Seq[Seq[Double]]): Unit = {
    assert(actual.length == expected.length)
    actual.zip(expected).foreach { case (row, want) =>
      assert(row.length == want.length)
      row.zip(want).foreach { case (value, target) =>
        assert(value == target || value.isNaN && target.isNaN || math.abs(value - target) < 1e-10,
          s"expected $target, got $value")
      }
    }
  }

  test("empty input yields the requested matrix and complete feature schema") {
    val empty = Seq(Double.NaN, Double.NaN)
    val zeros = Seq(0.0, 0.0)
    val expected = Seq(empty, empty, zeros, zeros, empty, empty, empty)
    for (input <- Seq(sparkContext.emptyRDD[IFeature], records())) {
      val result = ODAnalyst.odAnalyst(input, ranges, attributes, stats)
      val row = result.toIFeature
      val fields = for (stat <- stats; attr <- attributes) yield StructField(s"${attr}_$stat", DoubleType)
      assert(row.schema == StructType(StructField("Start and End", StringType) +: fields))
      assert(row.getString(0) == ranges.toString)
      assertMatrix(result.resultValues, expected)
      assertMatrix((1 until row.length).map(row.getDouble).grouped(2).map(_.toArray).toArray, expected)
    }
  }

  test("seven population statistics accept numeric fields and strings and skip nulls per field") {
    val data = records(feature(2, null), feature(4.0, "9"), feature("6", 3), feature(null, 6.0))
    val result = ODAnalyst.odAnalyst(data, ranges, attributes, stats)
    val expected = Seq(Seq(2.0, 3.0), Seq(6.0, 9.0), Seq(3.0, 3.0), Seq(12.0, 18.0),
      Seq(4.0, 6.0), Seq(8.0 / 3, 6.0), Seq(math.sqrt(8.0 / 3), math.sqrt(6.0)))
    assertMatrix(result.resultValues, expected)
  }

  test("malformed strings and other nonnumeric field values identify the offending attribute") {
    for (bad <- Seq("garbage", true)) {
      val err = intercept[SparkException] {
        ODAnalyst.odAnalyst(records(feature("1", bad)), ranges, attributes, Array(SUM))
      }
      val causes = Iterator.iterate[Throwable](err)(_.getCause).takeWhile(_ != null)
      assert(causes.exists(e => e.isInstanceOf[IllegalArgumentException] && e.getMessage.contains("duration")))
    }
  }

  test("null empty and non-line geometries and endpoints outside or on the boundary are skipped") {
    val rejected = Seq(null, "LINESTRING EMPTY", "POINT (1 1)", "LINESTRING (0 1, 4 4)",
      "LINESTRING (1 1, 3 4)", "LINESTRING (4 4, 1 1)", "LINESTRING (1 1, 8 8)")
    val rows = rejected.map(wkt => feature("ignored", null,
      if (wkt == null) null else new WKTReader().read(wkt))) :+ feature("7", null)
    val result = ODAnalyst.odAnalyst(records(rows: _*), ranges, attributes, stats)
    val n = Double.NaN
    assertMatrix(result.resultValues, Seq(Seq(7.0, n), Seq(7.0, n), Seq(1.0, 0.0), Seq(7.0, 0.0),
      Seq(7.0, n), Seq(0.0, n), Seq(0.0, n)))
  }

  test("variance and standard deviation preserve small differences at large offsets and constants") {
    val offset = 1e12
    val rows = Seq(-3, -1, 1, 3).map(d => feature(offset + d, 9.0))
    val result = ODAnalyst.odAnalyst(records(rows: _*), ranges, attributes, Array(VARIANCE, STDDEVIATION))
    assertMatrix(result.resultValues, Seq(Seq(5.0, 0.0), Seq(math.sqrt(5), 0.0)))
  }

  private def extremeStats(values: Seq[Double], partitions: Int): Array[Double] = {
    val input = sparkContext.parallelize(values.map(v => feature(v, null)), partitions)
    ODAnalyst.odAnalyst(input, ranges, Array("fare"), Array(SUM, AVERAGE, VARIANCE, STDDEVIATION))
      .resultValues.map(_(0))
  }

  for (partitions <- Seq(1, 2); reversed <- Seq(false, true)) {
    test(s"finite extreme variance survives $partitions partitions, reversed=$reversed") {
      val values = Seq(0.0, 1.5e154)
      val result = extremeStats(if (reversed) values.reverse else values, partitions)
      assert(math.abs(result(2) / 5.625e307 - 1.0) < 1e-14)
      assert(math.abs(result(3) / 7.5e153 - 1.0) < 1e-14)
    }

    test(s"opposite extreme values cancel in $partitions partitions, reversed=$reversed") {
      val values = Seq(1e308, -1e308)
      val result = extremeStats(if (reversed) values.reverse else values, partitions)
      assert(result(0) == 0.0)
      assert(result(1) == 0.0)
      assert(result(2) == Double.PositiveInfinity)
      assert(math.abs(result(3) / 1e308 - 1.0) < 1e-14)
    }
  }

  test("finite totals and means survive intermediate sum and second-moment overflow") {
    val values = Seq(1e308, 1e308, -1e308)
    for (order <- Seq(values, values.reverse); partitions <- Seq(1, 3)) {
      val result = extremeStats(order, partitions)
      assert(result(0) == 1e308)
      assert(math.abs(result(1) / (1e308 / 3) - 1.0) < 1e-14)
    }
    val moderate = extremeStats(Seq(1.5e154, 0.0, 1.5e154, 0.0), 2)
    assert(math.abs(moderate(2) / 5.625e307 - 1.0) < 1e-14)
  }

  test("zero dimensions retain all requested rows and a usable feature") {
    for (input <- Seq(records(), records(feature("1", "3")))) {
      val noStats = ODAnalyst.odAnalyst(input, ranges, attributes, Array.empty[Value])
      assert(noStats.resultValues.isEmpty)
      assert(noStats.toIFeature.schema.fieldNames.toSeq == Seq("Start and End"))
      val noFields = ODAnalyst.odAnalyst(input, ranges, Array.empty[String], stats)
      assert(noFields.resultValues.length == stats.length)
      assert(noFields.resultValues.forall(_.isEmpty))
      assert(noFields.toIFeature.schema == noStats.toIFeature.schema)
    }
  }

  test("one or seven statistics on two fields visit every source row once") {
    val data = records(feature("2", "1"), feature("4", "3"), feature("6", "5"))
    def measure(requested: Array[Value]): (ODAnalystResult, Long) = {
      val visits = sparkContext.longAccumulator
      val observed = data.map { row => visits.add(1L); row }
      (ODAnalyst.odAnalyst(observed, ranges, attributes, requested), visits.value.longValue)
    }
    val (one, oneVisits) = measure(Array(SUM))
    val (all, allVisits) = measure(stats)
    val variance = 8.0 / 3
    assertMatrix(one.resultValues, Seq(Seq(12.0, 9.0)))
    assertMatrix(all.resultValues, Seq(Seq(2.0, 1.0), Seq(6.0, 5.0), Seq(3.0, 3.0), Seq(12.0, 9.0),
      Seq(4.0, 3.0), Seq(variance, variance), Seq(math.sqrt(variance), math.sqrt(variance))))
    assert((oneVisits, allVisits) == ((3L, 3L)))
  }
}
