
package org.stanalysis.io.formatv2.geojsonv2

import org.stanalysis.core.spatialType.{Feature, PointND}
import org.stanalysis.io.formatv1.geojson.GeoJSONFeatureWriter
import org.apache.commons.compress.compressors.bzip2.{BZip2CompressorInputStream, BZip2CompressorOutputStream}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat
import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.functions.udf
import org.apache.spark.sql.udf.function.tool.GeometrySerializer
import org.apache.spark.st_analysis.utils.SpatialTest
import org.locationtech.jts.geom.GeometryFactory
import org.scalatest.FunSuite

import java.io._
import java.nio.file.Files
import java.util.Random


class GeoJSONSourceTest extends FunSuite with SpatialTest {
  test("schema of a geojson file") {
    val geoJsonPath = "data/Riverside_ParcelLines.geojson/Riverside_ParcelLines.geojson"
    val avroFilePath = "output111.avro"
    //    val input = locateResource("data/11.geojson")
    val dataframe = sparkSession.read.format("geojson").load(geoJsonPath)

    // Create a UDF.
    val serializeUDF = udf(GeometrySerializer.serialize _)
    val df2 = dataframe.withColumn("geometry", serializeUDF(dataframe("geometry"))).repartition(1)
    df2.write.format("avro").option("compression", "bzip2").mode("Overwrite").save("output111.avro")
    val originalSize = Files.size(new File(geoJsonPath).toPath)
    val newSize = Files.size(new File(avroFilePath).toPath)
    System.out.println("avro size/ geoJson size: " + newSize / originalSize)
    //
    //    val schema = dataframe.schema
    //    assertResult(4)(schema.size)
    //    assertResult(2)(dataframe.count())
  }

  test("read compressed file") {
    val input = locateResource("/io/allfeatures.geojson.bz2")
    val dataframe = sparkSession.read.format("geojson").load(input.getPath)
    assertResult(7)(dataframe.count())
  }

  test("Big compressed file") {
    val inFile = new File(scratchDir, "test.geojson.bz2")
    try {
      // TODO: Use the new GeoJSONWriter
      val out = new BZip2CompressorOutputStream(new FileOutputStream(inFile.toString))
      val writer = new GeoJSONFeatureWriter
      writer.initialize(out, new Configuration)
      val numPoints = 10000
      var random = new Random(0)
      for (_ <- 0 until numPoints) {
        val p = new PointND(new GeometryFactory, 2)
        p.setCoordinate(0, random.nextDouble)
        p.setCoordinate(1, random.nextDouble)
        val f = Feature.create(null, p)
        writer.write(f)
      }
      writer.close()

      // Now read the file in two splits
      val fileLength: Long = new File(inFile.toString).length
      random = new Random(0)
      val dataframe = sparkSession.read
        .option(FileInputFormat.SPLIT_MAXSIZE, fileLength / 2 + 1)
        .option(FileInputFormat.SPLIT_MINSIZE, fileLength / 2)
        .format("geojson").load(inFile.getPath)
      assertResult(2)(dataframe.rdd.getNumPartitions)
      assertResult(numPoints)(dataframe.count())
    } finally {
      inFile.delete()
    }
  }

  test("small GZ compressed file") {
    val input = locateResource("/io/MSBuilding.geojson.gz")
    val dataframe = sparkSession.read.format("geojson").load(input.getPath)
    assertResult(1)(dataframe.count())
  }

  test("Read a split that ends with a start object token") {
    // In this test, the split ends exactly at the START_OBJECT token "{" of a feature and it should read it.
    val input = locateResource("/io/features.geojson")
    for (splitPos <- 50 to 70) {
      val dataframe = sparkSession.read
        .option(FileInputFormat.SPLIT_MAXSIZE, splitPos)
        .format("geojson").load(input.getPath)
      assertResult(2)(dataframe.count())
    }
  }

  test("Read three splits") {
    val testFile = new File(scratchDir, "input.geojson")
    try {
      val out = new PrintStream(new FileOutputStream(testFile))
      val expectedNumRecords = 4
      out.println("""{"type":"FeatureCollection","features":[""")
      for (_ <- 1 until expectedNumRecords) {
        out.println("""{"type":"Feature","geometry":{"type":"Polygon","coordinates":[[[-70,453],[-75,51],[150,30],[-70,453]]]},"properties":{}},""")
      }
      out.println("""{"type":"Feature","geometry":{"type":"Polygon","coordinates":[[[-70,453],[-75,51],[150,30],[-70,453]]]},"properties":{}}""")
      out.println("]}")
      out.close()

      val fileLength = testFile.length()
      val dataframe = sparkSession.read
        .option(FileInputFormat.SPLIT_MAXSIZE, fileLength / 3)
        .format("geojson").load(testFile.getPath)
      assertResult(expectedNumRecords)(dataframe.count())
    } finally {
      testFile.delete()
    }
  }

  test("Write dataframe to geojson") {
    val input = locateResource("/io/linestrings.geojson")
    val dataframe = sparkSession.read.format("geojson").load(input.getPath)
    val outputPath = new File(scratchDir, "test_output")
    dataframe.write.format("geojson").mode(SaveMode.Overwrite).save(outputPath.getPath)
    val files = outputPath.listFiles(new FilenameFilter {
      override def accept(dir: File, name: String): Boolean = name.startsWith("part")
    })
    assertResult(1)(files.length)
  }

  test("Write GeoJSON compressed file") {
    val input = locateResource("/io/linestrings.geojson")
    val dataframe = sparkSession.read.format("geojson").load(input.getPath)
    val outputPath = new File(scratchDir, "test_output.bz2")
    dataframe.write.format("geojson").mode(SaveMode.Overwrite).save(outputPath.getPath)
    val files = outputPath.listFiles(new FilenameFilter {
      override def accept(dir: File, name: String): Boolean = name.startsWith("part")
    })
    assertResult(1)(files.length)
    assert(files(0).getPath.endsWith(".geojson.bz2"))
    // Try to read it back and confirm it is compressed
    val in = new BZip2CompressorInputStream(new FileInputStream(files(0)))
    in.read()
    in.close()
  }
}
