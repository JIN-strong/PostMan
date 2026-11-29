
package org.stanalysis.operations

import org.stanalysis.ReadWriteMixinFunctions
import org.stanalysis.core.partitioner.GridPartitioner
import org.stanalysis.core.spatialType.{EnvelopeND, IFeature}
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.apache.spark.rdd.RDD
import org.apache.spark.st_analysis.utils.ScalaSparkTest
import org.locationtech.jts.geom.{Envelope, GeometryFactory, PrecisionModel}
import org.scalatest.FunSuite

class RangeQueryTest extends FunSuite with ScalaSparkTest {

  test("RangeQueryFilterPartitionsInMemory") {
    val testFile = makeFileCopy("/spark/test111.points")
    val data: SpatialRDD = sparkContext.readCSVPoint(testFile.getPath)
    val mbr = data.summary
    val gridPartitioner = new GridPartitioner(mbr, Array(2, 2))
    val partitionedData = data.spatialPartition(gridPartitioner)
    assertResult(4)(partitionedData.getNumPartitions)
    assertResult(true)(partitionedData.partitioner.isDefined)
    val filteredData = partitionedData.rangeQuery(
      new EnvelopeND(new GeometryFactory, 2, -100, 30, -90, 40))
    assertResult(1)(filteredData.getNumPartitions)
  }

  test("RangeQueryWithDifferentCRS") {
    val testFile = makeFileCopy("/spark/test111.points")
    val data: SpatialRDD = sparkContext.readCSVPoint(testFile.getPath)
    val mbr = data.summary
    val gridPartitioner = new GridPartitioner(mbr, Array(4, 4))
    val partitionedData = data.spatialPartition(gridPartitioner)
//    assert(partitionedData.getNumPartitions == 4)
    assert(partitionedData.partitioner.isDefined)
    val filteredData = partitionedData.rangeQuery(new GeometryFactory(new PrecisionModel(), 3857)
      .toGeometry(new Envelope(-11131949.07932735607028, -10018754.171394621953368,
        3503549.843504375312477, 4865942.279503175057471)))
    print(filteredData.count())
//    assertResult(1)(filteredData.getNumPartitions)
//    assertResult(5)(filteredData.count())
    while(true){

    }
  }

  test("RangeQueryFilterPartitionFromDiskIndex") {
    val testFile = makeDirCopy("/spark/sjoinr.grid")
    val data: RDD[IFeature] = sparkContext.readWKTFile(testFile.getPath, 0)
    assertResult(2)(data.getNumPartitions)
    assertResult(true)(data.partitioner.isDefined)
    val filteredData = data.rangeQuery(new EnvelopeND(new GeometryFactory, 2, 0, 0, 5, 5))
    assertResult(1)(filteredData.getNumPartitions)
  }

  test("RangeQueryFilterPruneAllPartitions") {
    val testFile = makeDirCopy("/spark/sjoinr.grid")
    val data: RDD[IFeature] = sparkContext.readWKTFile(testFile.getPath, 0)
    assertResult(2)(data.getNumPartitions)
    assertResult(true)(data.partitioner.isDefined)
    val filteredData = data.rangeQuery(new EnvelopeND(new GeometryFactory, 2, -1, -1, -.5, -.5))
    assertResult(true)(filteredData.isEmpty())
  }
}
