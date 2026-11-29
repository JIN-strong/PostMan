package org.stanalysis.geometry.utils

import org.apache.spark.sql.{SaveMode, SparkSession}
import org.apache.spark.sql.functions.{column, regexp_replace}

object sampleCSV {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("sampleCSV")
      .master("local[*]")
      .getOrCreate()

    val n = 1000000 // 100w


    var input = "data/1kwOSM2015_road-network.csv"
    var output = "data/OSM2015_road-network.csv/1kwOSM2015_road-network_"
    val xx = spark.read.option("header", false).option("sep","\t").csv(input)

    val y = xx.withColumn("_c5", regexp_replace(column("_c5"), "\\\\", ""))
      .withColumn("_c5", regexp_replace(column("_c5"), "\\\\\"", "\"")).coalesce(1)

    y.write.mode(SaveMode.Overwrite).option("sep","\t").option("quote", "").csv(output)
    //
    //     input = "data/OSM2015_buildings.csv/1kwOSM2015_buildings.csv"
    //    output = "data/OSM2015_buildings.csv/100wOSM2015_buildings"
    //    spark.read.option("header", false).csv(input).limit(n).write.csv(output)
  }


}
