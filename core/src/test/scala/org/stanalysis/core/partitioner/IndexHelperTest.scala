
package org.stanalysis.core.partitioner

import org.stanalysis.core.spatialType.{EnvelopeNDLite, Feature, IFeature}
import org.stanalysis.io.formatv1.function.FeatureReader
import org.apache.spark.rdd.RDD
import org.apache.spark.st_analysis.utils.SpatialTest
import org.locationtech.jts.geom._
import org.scalatest.FunSuite

import java.io.File


class IndexHelperTest extends FunSuite with SpatialTest {


  test("partition features and write index") {
    val geometryFactor: GeometryFactory = FeatureReader.DefaultGeometryFactory
    val features = sparkContext.parallelize(Seq[IFeature](
      Feature.create(null, geometryFactor.createPoint(new Coordinate(1, 1))),
      Feature.create(null, geometryFactor.createPoint(new Coordinate(3, 1))),
      Feature.create(null, geometryFactor.createPoint(new Coordinate(1, 2))),
    ))
    val partitionedFeatures: RDD[IFeature] = IndexHelper.partitionFeatures2(features,
      new GridPartitioner(new EnvelopeNDLite(2, 0.0, 0.0, 4.0, 4.0), Array(2, 2)))
    assert(partitionedFeatures.partitioner.isDefined)
    assert(partitionedFeatures.partitioner.get.isInstanceOf[SpatialPartitioner])
    assert(partitionedFeatures.getNumPartitions > 1)
    val outPath = new File(scratchDir, "index")
    IndexHelper.saveIndex2(partitionedFeatures, outPath.getPath, "oformat" -> "geojson")
//    printf(outPath.getPath)
    val files: Array[File] = outPath.listFiles(file => !file.getName.endsWith(".crc"))
    assertResult(4)(files.length)
  }

  test("Multiple partition features and write index in the same path") {
    val geometryFactor: GeometryFactory = FeatureReader.DefaultGeometryFactory
    val features = sparkContext.parallelize(Seq[IFeature](
      Feature.create(null, geometryFactor.createPoint(new Coordinate(1, 1))),
      Feature.create(null, geometryFactor.createPoint(new Coordinate(3, 1))),
      Feature.create(null, geometryFactor.createPoint(new Coordinate(1, 2))),
    ))
    val partitionedFeatures: RDD[IFeature] = IndexHelper.partitionFeatures2(features,
      new GridPartitioner(new EnvelopeNDLite(2, 0.0, 0.0, 4.0, 4.0), Array(2, 2)))
    assert(partitionedFeatures.partitioner.isDefined)
    assert(partitionedFeatures.partitioner.get.isInstanceOf[SpatialPartitioner])
    assert(partitionedFeatures.getNumPartitions > 1)
    val outPath = new File(scratchDir, "index")
    IndexHelper.saveIndex2(partitionedFeatures, outPath.getPath, "oformat" -> "wkt(0)")
    IndexHelper.saveIndex2(partitionedFeatures, outPath.getPath, "oformat" -> "wkt(0)")
    val files: Array[File] = outPath.listFiles(file => !file.getName.endsWith(".crc"))
    assertResult(7)(files.length)
  }
}
