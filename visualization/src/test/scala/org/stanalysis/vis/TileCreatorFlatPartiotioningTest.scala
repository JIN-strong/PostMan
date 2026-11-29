package org.stanalysis.vis

import java.awt.Color
import java.awt.image.BufferedImage
import java.io.{ByteArrayInputStream, ByteArrayOutputStream}
import org.stanalysis.common.util.STOptions
import org.stanalysis.core.spatialType.{EnvelopeNDLite, Feature, PointND}
import org.apache.spark.st_analysis.utils.ScalaSparkTest

import javax.imageio.ImageIO
import org.locationtech.jts.geom.GeometryFactory
import org.scalatest.FunSuite



class TileCreatorFlatPartiotioningTest extends FunSuite with ScalaSparkTest {

  test("Simple Create") {
    val mbr = new EnvelopeNDLite(2, 0, 0, 4, 4)
    val features = Array(
      (TileIndex.encode(0, 0, 0), Feature.create(null, new PointND(new GeometryFactory, 2, 0, 0))),
      (TileIndex.encode(1, 0, 0), Feature.create(null, new PointND(new GeometryFactory, 2, 0, 0))),
      (TileIndex.encode(2, 0, 0), Feature.create(null, new PointND(new GeometryFactory, 2, 0, 0))),
      (TileIndex.encode(0, 0, 0), Feature.create(null, new PointND(new GeometryFactory, 2, 3.5, 3.5))),
      (TileIndex.encode(1, 1, 1), Feature.create(null, new PointND(new GeometryFactory, 2, 3.5, 3.5))),
      (TileIndex.encode(2, 3, 3), Feature.create(null, new PointND(new GeometryFactory, 2, 3.5, 3.5))),
    )
    val plotter = new GeometricPlotter
    plotter.setup(new STOptions())
    val tiles: Iterator[(Long, Canvas)] = new TileCreatorFlatPartiotioning(features.iterator, mbr, plotter, 256, 256)
    assert(tiles.size == 5)
  }

  test("Create many records") {
    val mbr = new EnvelopeNDLite(2, 0, 0, 1024, 1024)
    val features = new Array[(Long, Feature)](1000)
    for (i <- features.indices) {
      features(i) = (TileIndex.encode(10, i, i), Feature.create(null, new PointND(new GeometryFactory, 2, i, i)))
    }
    val plotter = new GeometricPlotter
    plotter.setup(new STOptions())
    val tiles: Iterator[(Long, Canvas)] = new TileCreatorFlatPartiotioning(features.iterator, mbr, plotter, 256, 256)
    var size = 0
    tiles.foreach(tileIDCanvas => {
      val baos = new ByteArrayOutputStream
      val canvas = tileIDCanvas._2
      plotter.writeImage(canvas, baos, false)
      baos.close()
      val image: BufferedImage = ImageIO.read(new ByteArrayInputStream(baos.toByteArray))
      assert(new Color(image.getRGB(0, 0), true).getAlpha > 0)
      size += 1
    })
    assert(size == 1000)
  }
}
