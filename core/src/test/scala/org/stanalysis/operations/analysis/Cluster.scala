package org.stanalysis.operations.analysis


import org.stanalysis.io.formatv1.csv.CSVFeatureReader
import org.stanalysis.io.formatv1.function.SpatialFileRDD
import org.apache.spark.st_analysis.utils.ScalaSparkTest
import org.scalatest.FunSuite

class Cluster extends FunSuite with ScalaSparkTest {
  test("DBSCANCluster") {
    val cov = Map(2 -> 1, 1 -> 2, 0 -> 0, 3 -> 3)
    val csvPath = makeFileCopy("/analyst/labeled_data.csv")
    val features = new SpatialFileRDD(sparkContext, csvPath.getPath,
      Seq(SpatialFileRDD.InputFormat -> "point(0,1)", CSVFeatureReader.SkipHeader -> true,
        CSVFeatureReader.FieldSeparator -> ','))
    val result = features.dbscanCluster(0.3, 10, 250, 2)
    result.collect.foreach {
      {
        value =>
          if (cov(value(1).asInstanceOf[String].toInt) != value(2)) {
            println(s"expected: ${value(1)} but got ${value(2)} for $value")
          }
      }
    }
  }

  test("KmeansCluster") {
    val csvPath = makeFileCopy("/analyst/labeled_data.csv")
    val features = new SpatialFileRDD(sparkContext, csvPath.getPath,
      Seq(SpatialFileRDD.InputFormat -> "point(0,1)", CSVFeatureReader.SkipHeader -> true,
        CSVFeatureReader.FieldSeparator -> ','))
    val result = features.kmeansCluster(4, 20, 2)
  }
}