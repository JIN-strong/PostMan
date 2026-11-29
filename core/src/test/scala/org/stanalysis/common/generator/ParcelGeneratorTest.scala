
package org.stanalysis.common.generator

import org.apache.spark.st_analysis.utils.ScalaSparkTest

import org.scalatest.FunSuite

class ParcelGeneratorTest extends FunSuite with ScalaSparkTest {
  test("generate different numbers") {
    for (cardinality <- Seq(7, 15, 16, 1, 123)) {
      val partition = new RandomSpatialPartition(0, cardinality,
        2, 0,
        Seq(ParcelDistribution.SplitRange -> "0.1", ParcelDistribution.Dither -> "0.4"))
      val records = new ParcelGenerator(partition)
      assert(records.length == cardinality)
    }
  }

  test("no empty features") {
    val cardinality = 1000
    val partition = new RandomSpatialPartition(0, cardinality,
      2, 0,
      Seq(ParcelDistribution.SplitRange -> "0.1", ParcelDistribution.Dither -> "0.4"))
    val records = new ParcelGenerator(partition).toArray
    assert(!records.exists(f => f.getGeometry.isEmpty),
      s"Record #${records.indexWhere(f => f.getGeometry.isEmpty)} is empty")
  }
}
