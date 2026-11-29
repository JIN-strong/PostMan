//package org.stanalysis.core.example
//
//import org.stanalysis.common.enums.{FileDataSplitter, IndexType, PartitionerType}
//import org.apache.spark.serializer.KryoSerializer
//import org.apache.spark.{SparkConf, SparkContext}
//import org.locationtech.jts.geom.{Coordinate, Envelope, Geometry, GeometryFactory}
//import org.slf4j.{Logger, LoggerFactory}
//
//object QueryTimeExpr {
//  val logger: Logger = LoggerFactory.getLogger(getClass)
//
//  def main(args: Array[String]): Unit = {
//    //        val conf = new SparkConf().setAppName("expr").setMaster("local[*]")
//    val conf = new SparkConf().setAppName("expr-join-really")
//      .set("spark.serializer", classOf[KryoSerializer].getName)
//      .set("spark.kryo.registrator", classOf[STKryoRegistrator].getName)
//    val sc = new SparkContext(conf)
//    var formatMapper: FormatMapper[Geometry] = null
//    var spatialRDDStartTime = System.currentTimeMillis()
//    var spatialRDDEndTime = System.currentTimeMillis()
//
//    //        val csvPolygonInputLocation = "Spatiotemporal_data_management_system/src/test/resources/data/allPolygon.tsv"
//    //        val csvPointInputLocation = "path/to/point-data.csv"
//    //        val csvLineStringInputLocation = "Spatiotemporal_data_management_system/src/test/resources/data/allLineString.csv"
//
//    val csvPointInputLocation = args(0)
//    val csvLineStringInputLocation = args(1)
//    val csvPolygonInputLocation = args(2)
//
//    // PointRDD
//    val timingAccumulatorPoint = new TimingAccumulator
//    sc.register(timingAccumulatorPoint, "Point_timing_accumulator")
//    formatMapper = new FormatMapper(1, 1, FileDataSplitter.WKT, null).asInstanceOf[FormatMapper[Geometry]]
//    spatialRDDStartTime = System.currentTimeMillis()
//    val pointRDD = new TextSplitRDDProvider(formatMapper, new STOptions).ToSpatialRDD(sc, csvPointInputLocation, 1000000)
//    pointRDD.spatialPartitioning(PartitionerType.STRTREE, 1000000)
//    pointRDD.buildGlobalIndex(IndexType.STRTREE)
//    pointRDD.buildLocalIndex(IndexType.STRTREE, true)
//    spatialRDDEndTime = System.currentTimeMillis()
//    timingAccumulatorPoint.add(("point_rdd_creation_time", spatialRDDEndTime - spatialRDDStartTime))
//    queryTimeExpr(pointRDD, timingAccumulatorPoint, new Envelope(104.4, 104.5, 30.4, 30.6))
//
//    // LineStringRDD
//    //    val timingAccumulatorLineString = new TimingAccumulator
//    //    sc.register(timingAccumulatorLineString, "LineString_timing_accumulator")
//    //    formatMapper = new FormatMapper(1, 1, FileDataSplitter.WKT, null).asInstanceOf[FormatMapper[Geometry]]
//    //    spatialRDDStartTime = System.currentTimeMillis()
//    //    val linestringRDD = new TextSplitRDDProvider(formatMapper, new STOptions).ToSpatialRDD(sc, csvLineStringInputLocation, 5000)
//    //    linestringRDD.spatialPartitioning(PartitionerType.KDBTREE, 5000)
//    //    linestringRDD.buildGlobalIndex(IndexType.STRTREE)
//    //    linestringRDD.buildLocalIndex(IndexType.STRTREE, true)
//    //    spatialRDDEndTime = System.currentTimeMillis()
//    //    println("linestring_rdd_creation_time", spatialRDDEndTime - spatialRDDStartTime)
//    //    timingAccumulatorLineString.add(("linestring_rdd_creation_time", spatialRDDEndTime - spatialRDDStartTime))
//    //    queryTimeExpr(linestringRDD, timingAccumulatorLineString, new Envelope(104.4, 104.5, 30.5, 30.6))
//
//    // PolygonRDD
//    val timingAccumulatorPolygon = new TimingAccumulator
//    sc.register(timingAccumulatorPolygon, "Polygon_timing_accumulator")
//    formatMapper = new FormatMapper(0, 0, FileDataSplitter.WKT, null).asInstanceOf[FormatMapper[Geometry]]
//    spatialRDDStartTime = System.currentTimeMillis()
//    val polygonRDD = new TextSplitRDDProvider(formatMapper, new STOptions).ToSpatialRDD(sc, csvPolygonInputLocation, 5)
//    //    polygonRDD.spatialPartitioning(PartitionerType.STRTREE, 5)
//    //    polygonRDD.buildGlobalIndex(IndexType.STRTREE)
//    //    polygonRDD.buildLocalIndex(IndexType.STRTREE, true)
//    //    spatialRDDEndTime = System.currentTimeMillis()
//    //    timingAccumulatorPolygon.add(("polygon_rdd_creation_time", spatialRDDEndTime - spatialRDDStartTime))
//    //        queryTimeExpr(polygonRDD, timingAccumulatorPolygon, new Envelope(104.4, 104.5, 30.5, 30.6))
//
//    // Join query.
//    //    joinQuery(polygonRDD, linestringRDD, timingAccumulatorLineString)
//    joinQuery(polygonRDD, pointRDD, timingAccumulatorPoint)
//
//    timingAccumulatorPoint.value.foreach {
//      case (key, value) =>
//        logger.error(s"$key:$value")
//    }
//    //
//    //    timingAccumulatorLineString.value.foreach {
//    //      case (key, value) =>
//    //        logger.error(s"$key:$value")
//    //    }
//    //
//    //    timingAccumulatorPolygon.value.foreach {
//    //      case (key, value) =>
//    //        logger.error(s"$key:$value")
//    //    }
//  }
//
//  def queryTimeExpr(spatialRDD: SpatialRDD[Geometry], timingAccumulator: TimingAccumulator, range: Envelope): TimingAccumulator = {
//    var count: Long = 0
//    var queryStartTime = System.currentTimeMillis()
//    count = RangeQuery.SpatialRangeQuery(spatialRDD, range, SpatialPredicate.INTERSECTS, true).distinct().count()
//    println(("rangequery_execution_time", System.currentTimeMillis() - queryStartTime))
//    println("rangequery_count", count)
//    timingAccumulator.add(("rangequery_execution_time", System.currentTimeMillis() - queryStartTime))
//    timingAccumulator.add(("rangequery_count", count))
//
//    queryStartTime = System.currentTimeMillis()
//    val queryPoint = new GeometryFactory().createPoint(new Coordinate(104.25, 30.25))
//    val sp = KNNQuery.SpatialKnnQuery(spatialRDD, queryPoint, 25, true)
//    count = sp.size()
//    timingAccumulator.add(("KNNquery_execution_time", System.currentTimeMillis() - queryStartTime))
//    sp.forEach(x => {
//      logger.error(s"result:$x")
//    })
//    timingAccumulator.add(("KNNquery_count", count))
//
//    timingAccumulator
//  }
//
//  def joinQuery(spatialRDD1: SpatialRDD[Geometry], spatialRDD2: SpatialRDD[Geometry], timingAccumulator: TimingAccumulator): TimingAccumulator = {
//    var count: Long = 0
//    val queryStartTime = System.currentTimeMillis()
//    val joinParams = new JoinQuery.JoinParams(true, true)
//    spatialRDD1.spatialPartitioning(spatialRDD2.partitioner)
//    count = JoinQuery.spatialJoin(spatialRDD1, spatialRDD2, joinParams).distinct().count()
//    timingAccumulator.add(("JoinpolygonRDDquery_execution_time", System.currentTimeMillis() - queryStartTime))
//    timingAccumulator.add(("JoinpolygonRDDquery_count", count))
//    println("JoinpolygonRDDquery_count", count)
//    timingAccumulator
//  }
//}
