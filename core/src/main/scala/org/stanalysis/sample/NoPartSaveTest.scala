package org.stanalysis.sample

import org.stanalysis._
import org.stanalysis.common.util.{STOptions, TimingAccumulator}
import org.stanalysis.core.partitioner.{IndexHelper, SpatialPartitioner}
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.stanalysis.io.formatv1.csv.CSVFeatureReader
import org.stanalysis.io.formatv1.function.SpatialFileRDD
import org.apache.spark.SparkContext
import org.locationtech.jts.geom.{Coordinate, Envelope, GeometryFactory, Point}

object NoPartSaveTest extends SparkEnvSet {
  val timingAccumulator = new TimingAccumulator

  def main(args: Array[String]): Unit = {
    if (args.length < 2) {
      println("Usage: NoPartSaveTest <datasetPath> <queryType> <queryParameter>")
      System.exit(1)
    }

    val sc = sparkSession2("st-analysis-NoSaveTest-index-all")
      .sparkContext
    sc.register(timingAccumulator, "timing_accumulator")

//    val datasetPath ="data/OSM2015_road-network.csv/100wOSM2015_road-network.csv"
//    val queryType = "range"
//    val queryParameter = "141.5,142,52.0,52.5"

    val datasetPath = args(0)
    val queryType = args(1)
    val queryParameter = args(2)

    queryType.toLowerCase() match {
      case "range" => Range(sc, datasetPath,queryParameter)
      case "knn" => KNN(sc, datasetPath,queryParameter,args(3).toInt)
      case _ =>
        println(s"Invalid query type: $queryType. Supported types: range, knn")
        System.exit(1)
    }

    timingAccumulator.value.foreach {
      case (key, value) =>
        logger.error(s"$key:$value")
        println(s"$key:$value")
    }
  }


  def Part(sc: SparkContext, inputPath: String): SpatialRDD = {
    val opts = new STOptions()
    opts.set(SpatialFileRDD.InputFormat, "wkt(0)")
    opts.set(CSVFeatureReader.FieldSeparator, "\t")
    opts.set(SpatialFileRDD.Recursive, true)
    val gIndex = "str"
    val partitionerClass: Class[_ <: SpatialPartitioner] = IndexHelper.partitioners(gIndex)
    val rdds = Array(inputPath).zipWithIndex
      .map(ii => sc.spatialFile(ii._1, opts.retainIndex(ii._2)))
    val features: SpatialRDD = if (rdds.length == 1) rdds.head else sc.union(rdds)
    val partitionedFeatures: SpatialRDD = IndexHelper.partitionFeatures2(features, partitionerClass, _.getStorageSize, opts)
    partitionedFeatures
  }

  def Range(sc: SparkContext, inputPath: String, queryParameter: String): Unit = {
    val startTime = System.currentTimeMillis()
    val features = Part(sc, inputPath)
    val coordinates = parseCoordinates(queryParameter)
    val query = new GeometryFactory().toGeometry(new Envelope(coordinates._1, coordinates._2, coordinates._3, coordinates._4))
    val rangeRes = features.rangeQuery(query).count()
    timingAccumulator.add(("Range_execution_time:", System.currentTimeMillis() - startTime))
    timingAccumulator.add(("RangeCount:", rangeRes))
  }

  def KNN(sc: SparkContext, inputPath: String, queryParameter: String,k:Int): Unit = {
    val startTime = System.currentTimeMillis()
    val features = Part(sc, inputPath)
    val point = parsePoint(queryParameter)
    val res = features.KNNQuery(point, k)
    val opts = new STOptions()
    opts.set(SpatialFileRDD.InputFormat, "wkt(0)")
    opts.set(CSVFeatureReader.FieldSeparator, "\t")
    val outputFilePath = "hdfs://localhost:9000/user/example/knnresult/NoPartSaveTest"
    IndexHelper.saveIndex2(res,outputFilePath,opts)
    val knn = res.count()
    timingAccumulator.add(("KNN_execution_time:", System.currentTimeMillis() - startTime))
    timingAccumulator.add(("KNNCount:", knn))
  }

  // Parse a coordinate string into an Envelope.
  private def parseCoordinates(coordString: String): (Double, Double, Double, Double) = {
    val coordinates = coordString.split(",").map(_.trim.toDouble)
    (coordinates(0), coordinates(1), coordinates(2), coordinates(3))
  }

  // Parse a coordinate string into a Point.
  private def parsePoint(coordString: String): Point = {
    val coordinates = coordString.split(",").map(_.trim.toDouble)
    new GeometryFactory().createPoint(new Coordinate(coordinates(0), coordinates(1)))
  }
}
