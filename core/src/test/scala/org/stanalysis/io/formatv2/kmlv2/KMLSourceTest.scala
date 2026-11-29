
package org.stanalysis.io.formatv2.kmlv2

import org.apache.spark.sql.udt.GeometryDataType
import org.apache.commons.io.FileUtils
import org.apache.spark.sql.Row
import org.apache.spark.st_analysis.utils.SpatialTest
import org.apache.spark.sql.types._
import org.locationtech.jts.geom.{CoordinateXY, GeometryFactory}
import org.scalatest.FunSuite

import java.io._
import java.util.zip.ZipFile


class KMLSourceTest extends FunSuite with SpatialTest {
  val geometryFactory = new GeometryFactory

  test("Write a KML file") {
    val schema = StructType(Seq(
      StructField("geometry", GeometryDataType),
      StructField("key1", StringType),
      StructField("key2", IntegerType),
      StructField("key3", BooleanType),
    ))
    val geometry = geometryFactory.createPoint(new CoordinateXY(10, 20))
    val row = Row.apply(geometry, "value1", 999, true)
    val df = sparkSession.createDataFrame(sparkContext.parallelize(Seq(row)), schema)

    val outputPath = new File(scratchDir, "file1")
    try {
      df.write.format("kml").save(outputPath.getPath)
      // Check the output
      val files = outputPath.listFiles(new FilenameFilter {
        override def accept(dir: File, name: String): Boolean = name.startsWith("part")
      })
//      assertResult(1)(files.length)
      assert(files.head.getPath.endsWith(".kml"))
    } finally {
      FileUtils.deleteDirectory(outputPath)
    }
  }


  test("Write a KMZ file") {
    val schema = StructType(Seq(
      StructField("geometry", GeometryDataType),
      StructField("key1", StringType),
      StructField("key2", IntegerType),
      StructField("key3", BooleanType),
    ))
    val geometry = geometryFactory.createPoint(new CoordinateXY(10, 20))
    val row = Row.apply(geometry, "value1", 999, true)
    val df = sparkSession.createDataFrame(sparkContext.parallelize(Seq(row)), schema)

    val outputPath = new File(scratchDir, "file1")
    try {
      df.write.format("kmz").save(outputPath.getPath)
      // Check the output
      val files = outputPath.listFiles(new FilenameFilter {
        override def accept(dir: File, name: String): Boolean = name.startsWith("part")
      })
//      assertResult(1)(files.length)
      assert(files.head.getPath.endsWith(".kmz"))
      // Verify that it is a ZIP file
      val kmzFile = new ZipFile(files.head)
      val entries = kmzFile.entries()
      assert(entries.hasMoreElements)
      val entry = entries.nextElement()
      assertResult("index.kml")(entry.getName)
      kmzFile.close()
    } finally {
      FileUtils.deleteDirectory(outputPath)
    }
  }
}
