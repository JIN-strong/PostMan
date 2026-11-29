package org.stanalysis.io.formatv1

import org.stanalysis.common.util.STOptions
import org.stanalysis.core.spatialType.{Feature, GeometryReader, IFeature}
import org.stanalysis.io.formatv1.function.SpatialWriter
import org.apache.spark.rdd.RDD
import org.apache.spark.st_analysis.utils.ScalaSparkTest
import org.locationtech.jts.geom.CoordinateXY
import org.scalatest.FunSuite

import java.io.{File, FilenameFilter}


class SpatialWriterTest extends FunSuite with ScalaSparkTest {

  test("Write GeoJSON compressed file") {
    val outputPath = new File(scratchDir, "test.geojson.bz2")
    val features: RDD[IFeature] = sparkContext.parallelize(Seq(
      Feature.create(null, GeometryReader.DefaultGeometryFactory.createPoint(new CoordinateXY(1, 2)))
    ))
    SpatialWriter.saveFeatures(features, "geojson", outputPath.getPath, new STOptions())
    // Make sure that the final output file has .bz2 extension
    val files = outputPath.listFiles(new FilenameFilter {
      override def accept(dir: File, name: String): Boolean = name.endsWith(".bz2")
    })
    assertResult(1)(files.length)
  }

  test("Write non-compressed shapefile") {
    val outputPath = new File(scratchDir, "test.shp")
    val features: RDD[IFeature] = sparkContext.parallelize(Seq(
      Feature.create(null, GeometryReader.DefaultGeometryFactory.createPoint(new CoordinateXY(1, 2)))
    ))
    SpatialWriter.saveFeatures(features, "shapefile", outputPath.getPath, new STOptions())
    // Make sure that the final output file has .bz2 extension
    val files = outputPath.listFiles(new FilenameFilter {
      override def accept(dir: File, name: String): Boolean = {
        name.endsWith(".shp") || name.endsWith("shx") || name.endsWith("dbf")
      }
    })
    assertResult(3)(files.length)
  }

  test("Write a GeometryRDD with empty partitions") {
    // SpatialWriter should skip empty partitions instead of writing an empty file there. Issue #4
    val outputPath = new File(scratchDir, "test.csv")
    val features: RDD[IFeature] = sparkContext.parallelize(Seq(
      Feature.create(null, GeometryReader.DefaultGeometryFactory.createPoint(new CoordinateXY(1, 2)))
    ), 4)
    SpatialWriter.saveFeatures(features, "wkt", outputPath.getPath, new STOptions())
    // Make sure that only the non-empty partitions were written
    val files = outputPath.listFiles(new FilenameFilter {
      override def accept(dir: File, name: String): Boolean = name.endsWith(".csv")
    })
    assertResult(1)(files.length)
  }

  test("Write a GeometryRDD with one partition in compatibility mode") {
    // SpatialWriter should skip empty partitions instead of writing an empty file there. Issue #4
    val outputPath = new File(scratchDir, "test.csv")
    val features: RDD[IFeature] = sparkContext.parallelize(Seq(
      Feature.create(null, GeometryReader.DefaultGeometryFactory.createPoint(new CoordinateXY(1, 2)))
    ), 1)
    SpatialWriter.saveFeatures(features, "wkt", outputPath.getPath, "compatibility" -> true)
    // Verify that no output directory was created and that only one file was created.
    assert(outputPath.isFile, "Output path should point to a file not directory")
  }
}
