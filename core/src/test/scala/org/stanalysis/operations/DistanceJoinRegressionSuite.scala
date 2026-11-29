package org.stanalysis.operations

import org.apache.spark.sql.Row
import org.apache.spark.sql.types.{IntegerType, StringType, StructField, StructType}
import org.apache.spark.sql.udt.{GeometryDataType, UdtRegistrator}
import org.apache.spark.st_analysis.utils.ScalaSparkTest
import org.locationtech.jts.geom.Geometry
import org.locationtech.jts.io.WKTReader
import org.scalatest.FunSuite
import org.stanalysis._
import org.stanalysis.core.operations.SpatialJoinAlgorithms.ESJDistributedAlgorithm
import org.stanalysis.core.spatialType.{EmptyGeometry, Feature, IFeature}
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD

class DistanceJoinRegressionSuite extends FunSuite with ScalaSparkTest {
  private def feature(wkt: String, id: Int, label: String): IFeature =
    Feature.append(Feature.append(Feature.create(null, new WKTReader().read(wkt)), id, "id"),
      label, "label")

  private def feature(wkt: String, id: Int): IFeature = feature(wkt, id, s"feature-$id")

  private def rawFeature(geometry: Geometry, id: Int): IFeature = {
    val schema = StructType(Seq(
      StructField("g", GeometryDataType),
      StructField("id", IntegerType),
      StructField("label", StringType)))
    new Feature(Array[Any](geometry, id, s"feature-$id"), schema)
  }

  private def records(rows: IFeature*): SpatialRDD = sparkContext.parallelize(rows, 1)

  private def ids(joined: org.apache.spark.rdd.RDD[(IFeature, IFeature)]): Seq[(Int, Int)] =
    joined.collect().map { case (left, right) => (left.getInt(left.fieldIndex("id")), right.getInt(right.fieldIndex("id"))) }
      .sorted.toSeq

  test("distance join includes exactly five and excludes a 4.999 radius for default, BNLJ and PBSM") {
    val left = records(feature("POINT (0 0)", 1))
    val right = records(feature("POINT (5 0)", 2), feature("POINT (4.999 0)", 3))
    val methods = Seq[ESJDistributedAlgorithm](null, ESJDistributedAlgorithm.BNLJ, ESJDistributedAlgorithm.PBSM)

    for (method <- methods) {
      assert(ids(left.distanceJoin(right, 5.0, method)) == Seq((1, 2)))
      assert(left.distanceJoin(right, 4.999, method).isEmpty())
    }
  }

  test("zero radius matches intersecting and touching geometries but not disjoint geometries") {
    val left = records(feature("POLYGON ((0 0, 0 2, 2 2, 2 0, 0 0))", 1))
    val right = records(feature("POINT (1 1)", 2), feature("POINT (0 1)", 3),
      feature("POINT (3 1)", 4))

    assert(ids(left.distanceJoin(right, 0.0, ESJDistributedAlgorithm.BNLJ)) == Seq((1, 2), (1, 3)))
  }

  test("distance join rejects negative and non-finite radii") {
    val left = records(feature("POINT (0 0)", 1))
    val right = records(feature("POINT (1 0)", 2))

    for (distance <- Seq(-1.0, Double.NaN, Double.PositiveInfinity, Double.NegativeInfinity)) {
      intercept[IllegalArgumentException] {
        left.distanceJoin(right, distance, ESJDistributedAlgorithm.BNLJ)
      }
    }
  }

  test("distance join skips empty and null geometries") {
    val left = records(rawFeature(EmptyGeometry.instance, 1), rawFeature(null, 2),
      feature("POINT (0 0)", 3))
    val right = records(feature("POINT (1 0)", 4), rawFeature(EmptyGeometry.instance, 5),
      rawFeature(null, 6))

    assert(ids(left.distanceJoin(right, 1.0, ESJDistributedAlgorithm.BNLJ)) == Seq((3, 4)))
  }

  test("distance join preserves duplicate input records and their multiplicities") {
    val duplicate = feature("POINT (0 0)", 7, "duplicate")
    val matching = feature("POINT (3 0)", 8, "matching")
    val matchingDuplicate = feature("POINT (3 0)", 8, "matching")
    val left = records(duplicate, duplicate)
    val right = records(matching, matchingDuplicate)

    assert(ids(left.distanceJoin(right, 3.0, ESJDistributedAlgorithm.BNLJ)) ==
      Seq((7, 8), (7, 8), (7, 8), (7, 8)))
  }

  test("distance join unwraps the original left feature and preserves attributes") {
    val leftFeature = feature("POINT (0 0)", 9, "original-left")
    val rightFeature = feature("POINT (2 0)", 10, "original-right")
    val joined = records(leftFeature).distanceJoin(records(rightFeature), 2.0,
      ESJDistributedAlgorithm.BNLJ).first()

    assert(joined._1.isInstanceOf[Feature])
    assert(joined._1.getAs[String]("label") == "original-left")
    assert(joined._1.getInt(joined._1.fieldIndex("id")) == 9)
    assert(joined._1.getGeometry.toText == "POINT (0 0)")
    assert(joined._2.getAs[String]("label") == "original-right")
  }

  test("DataFrame distance join preserves schema, session, match, no-match and empty input") {
    UdtRegistrator.registerAll()
    val session = sparkSession.newSession()
    val schema = StructType(Seq(StructField("id", IntegerType, false), StructField("shape", GeometryDataType)))
    def frame(rows: Row*) = session.createDataFrame(sparkContext.parallelize(rows, 1), schema)

    val left = frame(Row(1, new WKTReader().read("POINT (0 0)")))
    val matchAtBoundary = frame(Row(2, new WKTReader().read("POINT (5 0)")))
    val tooFar = frame(Row(3, new WKTReader().read("POINT (5.001 0)")))

    val matched = left.distanceJoin(matchAtBoundary, 5.0, ESJDistributedAlgorithm.BNLJ)
    assert(matched.schema == StructType(schema ++ schema))
    assert(matched.sparkSession eq session)
    assert(matched.count() == 1)
    val row = matched.collect().head
    assert((row.getInt(0), row.getAs[Geometry](1).toText, row.getInt(2), row.getAs[Geometry](3).toText) ==
      (1, "POINT (0 0)", 2, "POINT (5 0)"))

    val noMatch = left.distanceJoin(tooFar, 5.0, ESJDistributedAlgorithm.BNLJ)
    assert(noMatch.schema == StructType(schema ++ schema))
    assert(noMatch.sparkSession eq session)
    assert(noMatch.count() == 0)

    val empty = left.distanceJoin(frame(), 5.0, ESJDistributedAlgorithm.BNLJ)
    assert(empty.schema == StructType(schema ++ schema))
    assert(empty.sparkSession eq session)
    assert(empty.count() == 0)
  }
}
