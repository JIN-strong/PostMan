package org.stanalysis.sample

import org.stanalysis.common.util.TimingAccumulator
import org.apache.spark.sql.SparkSession

object GPUAccTest extends SparkEnvSet {
  def main(args: Array[String]): Unit = {
    val timingAccumulator = new TimingAccumulator
    if (args.length < 2) {
      throw new Exception("Requires a data path.")
    }
    val inputPath = args(0)
    val outputPath = args(1)

    val spark = SparkSession.builder().getOrCreate()
    spark.sparkContext.register(timingAccumulator, "timing_accumulator")

    // You should set correct shapefile name by "--conf spark.cuspatial.sql.udf.shapeFileName"
    // register the udf and set its parameters via the runtime config
    spark.udf.register("haversine_distance", "com.nvidia.spark.rapids.udf.HaversineDistance")
    spark.udf.register("point_in_polygon", "com.nvidia.spark.rapids.udf.PointInPolygon")
    spark.udf.register("quad_point_in_polygon", "com.nvidia.spark.rapids.udf.QuadtreePointInPolygon")


    // read the points data
    var df = spark.read.parquet(inputPath)
    df = df.filter("x is not NULL and y is not NULL")
    df.count()

    var start = System.currentTimeMillis()
    df.selectExpr("x", "y", "haversine_distance(x, y, y, x) as haversine_distance").count()
    timingAccumulator.add("GPU_exp1", System.currentTimeMillis() - start)

    start = System.currentTimeMillis()
    df.selectExpr("x", "y", "point_in_polygon(x, y) as point_in_polygon").count()
    timingAccumulator.add("GPU_exp2", System.currentTimeMillis() - start)

    start = System.currentTimeMillis()
    df.selectExpr("x", "y", "quad_point_in_polygon(x, y) as quad_point_in_polygon").count()
    timingAccumulator.add("GPU_exp3", System.currentTimeMillis() - start)


    timingAccumulator.value.foreach {
      case (key, value) =>
        logger.debug(s"$key:$value")
        println(s"$key:$value")
    }


  }
}
