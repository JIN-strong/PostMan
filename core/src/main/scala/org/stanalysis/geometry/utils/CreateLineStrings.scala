import org.apache.spark.sql.functions.{col, _}
import org.apache.spark.sql.{DataFrame, Row, SaveMode, SparkSession}
import org.locationtech.jts.geom.{GeometryFactory, LineString}
import org.locationtech.jts.io.WKTReader

object CreateLineStrings {
  //  https://www.microsoft.com/en-us/research/publication/t-drive-trajectory-data-sample/
  //  http://spatialhadoop.cs.umn.edu/datasets.html
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("CreateLineStrings")
      .master("local[*]")
      .getOrCreate()

    val taxipath = "data/T-drive+Taxi+Trajectories/release/taxi_log_2008_by_id/*.txt"
    val geolifepath = "data/Geolife Trajectories/data/*/*.csv"
    val didipath = "data/xian_didi/xian/*"

    val taxi = read(spark, taxipath, 0, 2, 3)
    val geolife = read(spark, geolifepath, 0, 2, 3)
    val didi = read(spark, didipath, 0, 3, 4)
    val union = taxi.union(geolife).union(didi)

//    val lineStringDf = adjustRowCount(union, 1000)

//    val polygonDf = createPolygons(lineStringDf)

//    polygonDf.write
//      .options(Map("delimiter" -> "\t"))
//      .mode(SaveMode.Overwrite)
//      .csv("data/T-drive Taxi Trajectories/small/polygons")

    adjustRowCount(union, 100000).coalesce(1).write
      .options(Map("delimiter" -> "\t"))
      .mode(SaveMode.Overwrite)
      .csv("data/processed/10wLineString")

    adjustRowCount(union, 1000000).coalesce(1).write
      .options(Map("delimiter" -> "\t"))
      .mode(SaveMode.Overwrite)
      .csv("data/processed/100wLineString")

    adjustRowCount(union, 10000000).coalesce(1).write
      .options(Map("delimiter" -> "\t"))
      .mode(SaveMode.Overwrite)
      .csv("data/processed/1000wLineString")

//    println(union.count())
//
//    union.coalesce(4).write
//      .options(Map("delimiter" -> "\t"))
//      .mode(SaveMode.Overwrite)
//      .csv("data/processed/1yLineString")

    spark.stop()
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

    val grouped = df.groupBy("id").agg(collect_list(struct("lon", "lat")).alias("coordinates"))
    val convertToLinestring = udf { (coordinates: Seq[Row]) =>
      val chunkSize = 10 // Maximum number of points in each LineString.
      val linestrings = coordinates.grouped(chunkSize)
        .filter(chunk => chunk.length >= 2)
        .map { chunk =>
          val wkt = chunk.map { row =>
            s"${row.getDouble(0)} ${row.getDouble(1)}"
          }.mkString(", ")
          s"LINESTRING($wkt)"
        }
      linestrings.toArray
    }

    val result = grouped.withColumn("linestring", convertToLinestring(col("coordinates")))
    val explodedResult = result.select(col("id"), explode(col("linestring")).as("linestring"))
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


  def createPolygons(lineStrings: DataFrame): DataFrame = {
    val geometryFactory = new GeometryFactory()
    val convertToPolygonUDF = udf { (linestringWKT: String) =>
      val wktReader = new WKTReader(geometryFactory)
      val lineString = wktReader.read(linestringWKT).asInstanceOf[LineString]
      val coordinates = lineString.getCoordinates
      if (!coordinates.head.equals2D(coordinates.last)) {
        val closedCoordinates = coordinates :+ coordinates.head
        val closedLineString = geometryFactory.createLineString(closedCoordinates)
        val polygon = geometryFactory.createPolygon(closedLineString.getCoordinateSequence)
        polygon.toText
      } else {
        linestringWKT
      }
    }
    val dfWithPolygon = lineStrings.withColumn("polygon", convertToPolygonUDF(col("linestring")))
      .select(col("id"), col("polygon"))
    dfWithPolygon
  }

}

