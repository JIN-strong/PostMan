package org.stanalysis.sample

import org.stanalysis.common.util.{STOptions, TimingAccumulator}
import org.stanalysis.core.partitioner.{IndexHelper, SpatialPartitioner}
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.stanalysis.io.formatv1.function.{SpatialFileRDD, SpatialReader}
import org.apache.spark.sql.functions.expr

object GPUAccTestBaseline extends SparkEnvSet {
  def main(args: Array[String]): Unit = {
    val timingAccumulator = new TimingAccumulator

    val ss = sparkSession2("GPUAccTestBaseline")
    ss.sparkContext.register(timingAccumulator, "timing_accumulator")

    // Initialize inputs.
    val pointpath = args(0)
    val pointtable = ss.read.format("parquet").load(pointpath)
    pointtable.createOrReplaceTempView("pointtable")
    pointtable.count()

    val polygonpath = args(1)
    val polygons = ss.read.format("Shapefile").load(polygonpath)
    polygons.createOrReplaceTempView("polygons")
    polygons.count()

    val point = ss.sql("SELECT ST_Point(x, y) as geometry FROM pointtable")
    val pointDS = SpatialReader.dataFrameToSpatialRDD(point)
    pointDS.count()
    val polygonDS = new SpatialFileRDD(ss.sparkContext, polygonpath,
      Seq(SpatialFileRDD.InputFormat -> "shapefile"))
    polygonDS.count()

    val polygonpath2 = args(2)
    val polygonDS2 = new SpatialFileRDD(ss.sparkContext, polygonpath2,
      Seq(SpatialFileRDD.InputFormat -> "shapefile"))
    polygonDS2.count()

    // Haversine distance.
    var startTime = System.currentTimeMillis()
    ss.sql("SELECT ST_DistanceSphere(ST_Point(pointtable.x, pointtable.y), ST_Point(pointtable.y, pointtable.x)) FROM pointtable").count()
    timingAccumulator.add("CPU_exp1", System.currentTimeMillis() - startTime)

    // Point-in-polygon query.
    startTime = System.currentTimeMillis()
    ss.sql("SELECT polygons.*, pointtable.* FROM polygons ,pointtable WHERE ST_Contains(polygons.geometry, ST_Point(pointtable.x, pointtable.y))").count()
    timingAccumulator.add("CPU_exp2", System.currentTimeMillis() - startTime)

    // Measure point-in-polygon with the accelerated strategy.

    startTime = System.currentTimeMillis()
    val gIndex = "str"

    val partitionerClass: Class[_ <: SpatialPartitioner] = IndexHelper.partitioners(gIndex)
    IndexHelper.partitionFeatures2(pointDS, partitionerClass, _.getStorageSize, new STOptions()).spatialJoin(polygonDS).count()
    timingAccumulator.add("CPU_exp3", System.currentTimeMillis() - startTime)

    startTime = System.currentTimeMillis()
    IndexHelper.partitionFeatures2(pointDS, partitionerClass, _.getStorageSize, new STOptions()).spatialJoin(polygonDS2).count()
    timingAccumulator.add("CPU_exp4", System.currentTimeMillis() - startTime)

    timingAccumulator.value.foreach {
      case (key, value) =>
        logger.debug(s"$key:$value")
        println(s"$key:$value")
    }


  }
}
