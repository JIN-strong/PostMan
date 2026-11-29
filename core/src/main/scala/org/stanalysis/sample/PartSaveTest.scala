package org.stanalysis.sample

import org.stanalysis.ReadWriteMixinFunctions
import org.stanalysis.common.util.{STOptions, TimingAccumulator}
import org.stanalysis.core.partitioner.IndexHelper
import org.stanalysis.io.formatv1.csv.CSVFeatureReader
import org.stanalysis.io.formatv1.function.SpatialFileRDD
import org.apache.spark.SparkContext
import org.locationtech.jts.geom.{Coordinate, Envelope, GeometryFactory, Point}

object PartSaveTest extends SparkEnvSet {
  val timingAccumulator = new TimingAccumulator

  def main(args: Array[String]): Unit = {
    if (args.length < 2) {
      println("Usage: PartSaveTest <partedDatasetPath> <queryType> <queryParameter>")
      System.exit(1)
    }

    val sc = sparkSession2("st-analysis-NoSaveTest-index-all")
      .sparkContext
    sc.register(timingAccumulator, "timing_accumulator")

    //    val partedDatasetPath ="data/OSM2015_road-network.csv/100wOSM2015_road-network.csv"
    //    val queryType = "range"
    //    val queryParameter = "141.5,142,52.0,52.5"

    val partedDatasetPath = args(0)
    val queryType = args(1)
    val queryParameter = args(2)

    queryType.toLowerCase() match {
      case "range" => Range(sc, partedDatasetPath, queryParameter)
      case "knn" => KNN(sc, partedDatasetPath, queryParameter,args(3).toInt)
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

  def Range(sc: SparkContext, inputPath: String, queryParameter: String): Unit = {
    val startTime = System.currentTimeMillis()
    val opts = new STOptions()
    opts.set(SpatialFileRDD.InputFormat, "wkt(0)")
    opts.set(CSVFeatureReader.FieldSeparator, "\t")
    opts.set(SpatialFileRDD.Recursive, true)
    val features = sc.spatialFile(inputPath, opts)
    val coordinates = parseCoordinates(queryParameter)
    val query = new GeometryFactory().toGeometry(new Envelope(coordinates._1, coordinates._2, coordinates._3, coordinates._4))
    val rangeRes = features.rangeQuery(query).count()
    timingAccumulator.add(("Range_execution_time:", System.currentTimeMillis() - startTime))
    timingAccumulator.add(("RangeCount:", rangeRes))
  }

  def KNN(sc: SparkContext, inputPath: String, queryParameter: String,k:Int): Unit = {
    val startTime = System.currentTimeMillis()
    val opts = new STOptions()
    opts.set(SpatialFileRDD.InputFormat, "wkt(0)")
    opts.set(CSVFeatureReader.FieldSeparator, "\t")
    opts.set(SpatialFileRDD.Recursive, true)
    val features = sc.spatialFile(inputPath, opts)
    val point = parsePoint(queryParameter)
    val res = features.KNNQuery(point, k)
    val knn = features.count()
    val outputFilePath = "hdfs://localhost:9000/user/example/knnresult/PartSaveTest"
    IndexHelper.saveIndex2(res, outputFilePath, opts)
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
