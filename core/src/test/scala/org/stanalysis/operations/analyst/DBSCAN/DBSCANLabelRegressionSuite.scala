package org.stanalysis.operations.analyst.DBSCAN

import org.apache.spark.mllib.linalg.Vectors
import org.apache.spark.sql.types._
import org.apache.spark.sql.udt.GeometryDataType
import org.apache.spark.st_analysis.utils.ScalaSparkTest
import org.locationtech.jts.geom.{Coordinate, GeometryFactory}
import org.scalatest.FunSuite
import org.stanalysis.core.spatialType.{Feature, IFeature}

class DBSCANLabelRegressionSuite extends FunSuite with ScalaSparkTest {
  private def point(x: Double, id: String, value: Int): IFeature =
    Feature.create(new GeometryFactory().createPoint(new Coordinate(x, 0)),
      Array("id", "value"), Array(StringType, IntegerType), Array(id, value))

  private def attributes(feature: IFeature) =
    (feature.getAs[String]("id"), feature.getAs[Int]("value"), feature.getGeometry.getCoordinate.x)

  for (partitions <- Seq(0, 3); spatial <- Seq(false, true)) {
    test(s"empty input with $partitions partitions returns empty (toSpatial=$spatial)") {
      val input = if (partitions == 0) sparkContext.emptyRDD[IFeature]
        else sparkContext.parallelize(Seq.empty[IFeature], partitions)
      // DBSCAN.train persists its local clustering RDD, even when no clusters exist.
      val previousCaches = sparkContext.getPersistentRDDs.keySet
      val output = if (spatial) DBSCANCluster.toSpatial(input, 0.5, 2, 20, 2)
        else DBSCANCluster(input, 0.5, 2, 20, 2)
      assert((sparkContext.getPersistentRDDs.keySet -- previousCaches).isEmpty)
      assert(output.collect().isEmpty)
    }
  }

  test("both wrappers join model labels to every original feature") {
    val rows = Seq(point(0, "a", 5), point(0, "b", 8), point(0.1, "c", 13), point(8, "d", 21))
    val input = sparkContext.parallelize(rows, 3)
    val pairs = DBSCANCluster(input, 0.5, 2, 20, 2)
    val features = DBSCANCluster.toSpatial(input, 0.5, 2, 20, 2)
    val expected = rows.zip(Seq(1, 1, 1, 0)).map { case (row, label) => (attributes(row), label) }

    val fromPairs = pairs.collect().map { case (label, row) => (attributes(row), label) }
    val fromFeatures = features.collect().map(row => (attributes(row), row.getAs[Int]("clusterID")))
    assert(fromPairs.sortBy(_._1._1).toSeq == expected)
    assert(fromFeatures.sortBy(_._1._1).toSeq == expected)
    assert(pairs.toDebugString.contains("CoGroupedRDD"), pairs.toDebugString)
    assert(features.toDebugString.contains("CoGroupedRDD"), features.toDebugString)
  }

  for (spatial <- Seq(false, true)) {
    test(s"attachment retains decimal values and complete executor-side schema (toSpatial=$spatial)") {
      val metadata = new MetadataBuilder().putString("currency", "USD").build()
      val schema = StructType(Seq(
        StructField("location", GeometryDataType, nullable = false),
        StructField("fare", DecimalType(8, 2), nullable = false, metadata = metadata)))
      val input = sparkContext.parallelize(Seq("12.34", "98.70"), 2).map { fare =>
        val geometry = new GeometryFactory().createPoint(new Coordinate(1, 1))
        new Feature(Array(geometry, new java.math.BigDecimal(fare)), schema): IFeature
      }

      val labeled = if (spatial) DBSCANCluster.toSpatial(input, 0.5, 2, 20, 2)
        .map(row => (row.getAs[Int]("clusterID"), row))
      else DBSCANCluster(input, 0.5, 2, 20, 2)
      val observations = labeled.map { case (label, row) =>
        (row.schema.json, row.getDecimal(1).toPlainString, label)
      }.collect().sortBy(_._2)
      val expectedSchema = if (spatial) schema.add("clusterID", IntegerType) else schema
      assert(observations.toSeq == Seq("12.34", "98.70").map(fare => (expectedSchema.json, fare, 1)))
    }
  }

  test("conflicting and repeated labels assign the smallest positive cluster once per feature") {
    val first = point(1, "a", 5)
    val rows = Seq(first, first, point(1, "b", 8), point(2, "c", 13), point(3, "d", 21))
    val keyed = sparkContext.parallelize(rows.map { row =>
      (Vectors.dense(row.getGeometry.getCoordinate.x, 0), row)
    }, 3)
    val candidates = Seq(1 -> 7, 1 -> 2, 2 -> 0, 1 -> 2, 1 -> 0, 1 -> -1, 1 -> 9, 2 -> 0, 3 -> -1)
    val visited = sparkContext.longAccumulator("candidate labels read")
    val labels = sparkContext.parallelize(candidates, 4).map { case (x, label) =>
      visited.add(1)
      (Vectors.dense(x.toDouble, 0), label)
    }.setName("candidate labels")
    val result = DBSCANCluster.attachLabels(keyed, labels)
    assert(visited.value == 0)

    val actual = result.collect().map { case (label, row) => (attributes(row), label) }
    assert(actual.sortBy(_._1._1).toSeq == rows.zip(Seq(2, 2, 2, 0, 0)).map {
      case (row, label) => (attributes(row), label)
    })
    assert(visited.value == candidates.size)
    assert(result.toDebugString.contains("candidate labels"), result.toDebugString)
  }

  test("an input without a candidate label survives as unknown") {
    val row = point(4, "unlabeled", 34)
    val keyed = sparkContext.parallelize(Seq(Vectors.dense(4, 0) -> row))
    val labels = sparkContext.parallelize(Seq(Vectors.dense(5, 0) -> 10))
    val actual = DBSCANCluster.attachLabels(keyed, labels).collect()
    assert(actual.map { case (label, feature) => (label, attributes(feature)) }.toSeq == Seq(0 -> attributes(row)))
  }
}
