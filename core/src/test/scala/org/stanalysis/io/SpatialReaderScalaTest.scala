package org.stanalysis.io

import org.stanalysis.ReadWriteMixinFunctions
import org.stanalysis.common.util.STOptions
import org.stanalysis.core.partitioner.{CellPartitioner, SpatialPartitioner}
import org.stanalysis.core.spatialType.{EnvelopeNDLite, IFeature}
import org.stanalysis.io.formatv1.function.SpatialFileRDD
import org.apache.spark.rdd.RDD
import org.apache.spark.st_analysis.utils.ScalaSparkTest
import org.scalatest.FunSuite



class SpatialReaderScalaTest extends FunSuite with ScalaSparkTest {

  test("ReadIndexedFile") {
    val indexedPath = makeDirCopy("/io/test_index2").getPath
    val loadedFile: RDD[IFeature] = sparkContext.spatialFile(indexedPath, "wkt",
      new STOptions(false).set("separator", ";"))
    assert(loadedFile.count() == 3)
    assert(loadedFile.partitions.length == 1)
    assert(loadedFile.partitioner.isDefined)
    assert(loadedFile.partitioner.get.isInstanceOf[SpatialPartitioner])
    val mbr0 = new EnvelopeNDLite()
    loadedFile.partitioner.get.asInstanceOf[SpatialPartitioner]
      .asInstanceOf[CellPartitioner].getPartitionMBR(0, mbr0)
    assert(mbr0.getMaxCoord(0) == 2.0)
  }

  test("Read splitted CSV file with header") {
    val inputPath = makeFileCopy("/io/test.partitions")
    sparkContext.hadoopConfiguration.setLong(SpatialFileRDD.MaxSplitSize, 1024)
    val data = sparkContext.readWKTFile(inputPath.getPath, "Geometry", '\t', true)
    assert(data.count() == 44)
  }

  test("Read CSV file with header") {
    val inputPath = makeFileCopy("/io/test.partitions")
    val data = sparkContext.readWKTFile(inputPath.getPath, "Geometry", '\t', true)
    val feature = data.first()
    assert(feature.getAttributeName(0) == "ID")
    assert(feature.getAttributeName(1) == "File Name")
  }
}
