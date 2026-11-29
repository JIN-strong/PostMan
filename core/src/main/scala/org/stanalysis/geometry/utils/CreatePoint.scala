package org.stanalysis.utils

import org.apache.spark.sql.functions.{col, collect_list, explode, monotonically_increasing_id, struct, udf}
import org.apache.spark.sql.{DataFrame, Row, SaveMode, SparkSession}

object CreatePoint {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("CreatePoints")
      .master("local[*]")
      .getOrCreate()

    val taxipath = "data/T-drive+Taxi+Trajectories/release/taxi_log_2008_by_id/*.txt"
    val geolifepath = "data/Geolife Trajectories/data/*/*.csv"
    val didipath = "data/xian_didi/xian/*"

    val taxi = read(spark, taxipath, 0, 2, 3)
    val geolife = read(spark, geolifepath, 0, 2, 3)
    val didi = read(spark, didipath, 0, 3, 4)
    val union = taxi.union(geolife).union(didi)

    adjustRowCount(union, 100000).coalesce(1).write
      .options(Map("delimiter" -> "\t"))
      .mode(SaveMode.Overwrite)
      .csv("data/processed/10wpoints")

    adjustRowCount(union, 1000000).coalesce(1).write
      .options(Map("delimiter" -> "\t"))
      .mode(SaveMode.Overwrite)
      .csv("data/processed/100wpoints")

    adjustRowCount(union, 10000000).coalesce(1).write
      .options(Map("delimiter" -> "\t"))
      .mode(SaveMode.Overwrite)
      .csv("data/processed/1000wpoints")

    union.coalesce(4).write
      .options(Map("delimiter" -> "\t"))
      .mode(SaveMode.Overwrite)
      .csv("data/processed/1ypoints")
  }

  def read(sparkSession: SparkSession, path: String, id: Int, lon: Int, lat: Int): DataFrame = {
    // Read the text file.
    val textData = sparkSession.read.text(path)
    // Parse comma-separated values into a DataFrame.
    val df = textData.selectExpr("split(value, ',') as data").select(
      col("data")(id).as("id"),
      col("data")(lon).as("lon"),
      col("data")(lat).as("lat")
    ).withColumn("lon", col("lon").cast("double"))
      .withColumn("lat", col("lat").cast("double"))

    val convertToPoint = udf { (lon: Double, lat: Double) =>
      s"POINT($lon $lat)"
    }
    val dfWithPoint = df.withColumn("point", convertToPoint(col("lon"), col("lat")))

    // Expand generated arrays with explode.
    val explodedResult = dfWithPoint.select(col("id"), col("point"))
    explodedResult
  }

  def adjustRowCount(df: DataFrame, targetRowCount: Int): DataFrame = {
    var currentRowCount = df.count()
    if (currentRowCount < targetRowCount) {
      while (currentRowCount < targetRowCount) {
        val additionalRowCount = targetRowCount - currentRowCount
        val replicatedData = df.sample(withReplacement = true, fraction = additionalRowCount.toDouble / currentRowCount)
        df.union(replicatedData)
        currentRowCount = df.count()
      }
      df
    } else if (currentRowCount > targetRowCount) {
      df.sample(withReplacement = false, fraction = targetRowCount.toDouble / currentRowCount)
    } else {
      df
    }
  }

}
