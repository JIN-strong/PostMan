package org.stanalysis.raster

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileUtil, Path}
import org.geotools.util.factory.Hints
import org.opengis.metadata.spatial.PixelOrientation
import org.opengis.parameter.GeneralParameterValue
import org.scalatest.{BeforeAndAfterEach, FunSuite}
import org.stanalysis.common.util.STOptions
import org.stanalysis.raster.core.RasterMetadata
import org.stanalysis.raster.io.tiff.ITiffReader

import java.awt.geom.AffineTransform
import java.nio.file.Files

class GeoTiffAffineRegressionSuite extends FunSuite with BeforeAndAfterEach {
  private val ModelTransformationTag: Short = 34264.toShort
  private val ModelTiepointTag: Short = 33922.toShort
  private val ModelPixelScaleTag: Short = 33550.toShort
  private var scratchDir: java.io.File = _
  private var fileSystem: org.apache.hadoop.fs.FileSystem = _

  override protected def beforeEach(): Unit = {
    scratchDir = Files.createTempDirectory("geotiff-affine-").toFile
    fileSystem = new Path(scratchDir.toURI).getFileSystem(new Configuration())
  }

  override protected def afterEach(): Unit = {
    if (scratchDir != null)
      FileUtil.fullyDelete(scratchDir)
  }

  private def scratchPath(filename: String): Path = new Path(scratchDir.toURI.resolve(filename))

  private def assertAffineEquals(expected: AffineTransform, actual: AffineTransform): Unit = {
    val expectedMatrix = new Array[Double](6)
    val actualMatrix = new Array[Double](6)
    expected.getMatrix(expectedMatrix)
    actual.getMatrix(actualMatrix)
    assert(expectedMatrix.sameElements(actualMatrix),
      s"Expected affine transform ${expectedMatrix.mkString("[", ", ", "]")} but got " +
        actualMatrix.mkString("[", ", ", "]"))
  }

  private def writeGeoTiff(path: Path, metadata: RasterMetadata,
                           tiles: Seq[MemoryTile[Int]]): Unit = {
    val writer = new GeoTiffWriter[Int](path, metadata, false, new STOptions())
    try tiles.foreach(writer.write) finally writer.close()
  }

  test("Legacy translate and scale round trip uses tiepoint and pixel scale") {
    val affine = new AffineTransform(2.5, 0.0, 0.0, -3.0, 101.25, 207.5)
    val metadata = new RasterMetadata(0, 0, 100, 100, 100, 100, 4326, affine)
    val tile = new MemoryTile[Int](0, metadata)
    tile.setPixelValue(10, 0, 123)
    tile.setPixelValue(50, 3, 44)
    val path = scratchPath("legacy-affine.tif")

    writeGeoTiff(path, metadata, Seq(tile))

    val tiffReader = ITiffReader.openFile(fileSystem, path)
    try {
      val raster = tiffReader.getLayer(0)
      assert(raster.getEntry(ModelTiepointTag) != null)
      assert(raster.getEntry(ModelPixelScaleTag) != null)
      assert(raster.getEntry(ModelTransformationTag) == null)
    } finally {
      tiffReader.close()
    }

    val reader = new GeoTiffReader[Int]()
    try {
      reader.initialize(fileSystem, path.toString, "0", new STOptions())
      assertResult(4326)(reader.metadata.srid)
      assertAffineEquals(affine, reader.metadata.g2m)
      assertResult(123)(reader.readTile(0).getPixelValue(10, 0))
      assertResult(44)(reader.readTile(0).getPixelValue(50, 3))
    } finally {
      reader.close()
    }
  }

  test("Full shear and rotation round trip preserves pixels, SRID, and both reader paths") {
    val affine = new AffineTransform(2.4, 0.35, -0.27, -1.8, 451.25, -92.75)
    val metadata = new RasterMetadata(0, 0, 6, 5, 6, 5, 4326, affine)
    val tile = new MemoryTile[Int](0, metadata)
    tile.setPixelValue(0, 0, 101)
    tile.setPixelValue(5, 4, 137)
    val path = scratchPath("full-affine.tif")

    writeGeoTiff(path, metadata, Seq(tile))

    val expectedMatrix = Array(
      2.4, -0.27, 0.0, 451.25,
      0.35, -1.8, 0.0, -92.75,
      0.0, 0.0, 1.0, 0.0,
      0.0, 0.0, 0.0, 1.0)
    val tiffReader = ITiffReader.openFile(fileSystem, path)
    try {
      val raster = tiffReader.getLayer(0)
      val entry = raster.getEntry(ModelTransformationTag)
      assert(entry != null, "Expected ModelTransformationTag to be written")
      val buffer = tiffReader.readEntry(entry, null)
      val actualMatrix = Array.fill(16)(buffer.getDouble())
      assert(actualMatrix.sameElements(expectedMatrix),
        s"Expected ${expectedMatrix.mkString("[", ", ", "]")} but got " +
          actualMatrix.mkString("[", ", ", "]"))
      assert(raster.getEntry(ModelTiepointTag) == null)
      assert(raster.getEntry(ModelPixelScaleTag) == null)
    } finally {
      tiffReader.close()
    }

    val reader = new GeoTiffReader[Int]()
    try {
      reader.initialize(fileSystem, path.toString, "0", new STOptions())
      assertResult(4326)(reader.metadata.srid)
      assertAffineEquals(affine, reader.metadata.g2m)
      assertResult(101)(reader.readTile(0).getPixelValue(0, 0))
      assertResult(137)(reader.readTile(0).getPixelValue(5, 4))
    } finally {
      reader.close()
    }

    val helperMetadata = GeoTiffReader.getRasterMetadata(fileSystem, path)
    assertResult(4326)(helperMetadata.srid)
    assertAffineEquals(affine, helperMetadata.g2m)
    assertResult(6)(helperMetadata.rasterWidth)
    assertResult(5)(helperMetadata.rasterHeight)
  }

  test("Full affine transform round trip preserves multiple tiles") {
    val affine = new AffineTransform(1.75, -0.42, 0.31, 1.6, -300.125, 88.5)
    val metadata = new RasterMetadata(0, 0, 100, 100, 50, 50, 4326, affine)
    val topLeft = new MemoryTile[Int](0, metadata)
    topLeft.setPixelValue(0, 1, 211)
    topLeft.setPixelValue(49, 49, 223)
    val bottomRight = new MemoryTile[Int](3, metadata)
    bottomRight.setPixelValue(51, 50, 307)
    bottomRight.setPixelValue(99, 99, 311)
    val path = scratchPath("full-affine-multitile.tif")

    writeGeoTiff(path, metadata, Seq(topLeft, bottomRight))

    val helperMetadata = GeoTiffReader.getRasterMetadata(fileSystem, path)
    assertResult(4326)(helperMetadata.srid)
    assertAffineEquals(affine, helperMetadata.g2m)

    val reader = new GeoTiffReader[Int]()
    try {
      reader.initialize(fileSystem, path.toString, "0", new STOptions())
      assertAffineEquals(affine, reader.metadata.g2m)
      assertResult(211)(reader.readTile(0).getPixelValue(0, 1))
      assertResult(223)(reader.readTile(0).getPixelValue(49, 49))
      assertResult(307)(reader.readTile(3).getPixelValue(51, 50))
      assertResult(311)(reader.readTile(3).getPixelValue(99, 99))
    } finally {
      reader.close()
    }
  }

  test("GeoTools reads the standard model transformation written by PostMan") {
    val affine = new AffineTransform(2.1, 0.28, -0.19, -1.7, 812.5, -44.25)
    val metadata = new RasterMetadata(0, 0, 4, 3, 4, 3, 4326, affine)
    val tile = new MemoryTile[Int](0, metadata)
    tile.setPixelValue(3, 2, 419)
    val path = scratchPath("geotools-full-affine.tif")

    writeGeoTiff(path, metadata, Seq(tile))

    val hints = new Hints(Hints.FORCE_LONGITUDE_FIRST_AXIS_ORDER, java.lang.Boolean.TRUE)
    val geoToolsReader = new org.geotools.gce.geotiff.GeoTiffReader(path.toString, hints)
    val coverage = geoToolsReader.read(Array.empty[GeneralParameterValue])
    try {
      val transform = coverage.getGridGeometry
        .getGridToCRS2D(PixelOrientation.UPPER_LEFT)
        .asInstanceOf[AffineTransform]
      assertAffineEquals(affine, transform)
    } finally {
      coverage.dispose(true)
      geoToolsReader.dispose()
    }
  }
}
