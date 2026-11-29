
package org.stanalysis.core.partitioner

import org.stanalysis.core.partitioner.IndexHelper.NumPartitions
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.stanalysis.common.enums.IndexType
import org.stanalysis.common.util.STOptions
import org.apache.spark.rdd.RDD
import org.locationtech.jts.index.SpatialIndex
import org.locationtech.jts.index.quadtree.Quadtree
import org.locationtech.jts.index.strtree.STRtree

/**
 * Mixin to add IO operations to SpatialRDD
 */
trait IndexMixin {
  implicit class IndexMixinFunctions(rdd: SpatialRDD) {
    /**
     * Partition a set of features according to a created spatial partitioner
     *
     * @param spatialPartitioner an initialized spatial partitioner
     * @return the same set of input features after partitioned
     */
    def spatialPartition(spatialPartitioner: SpatialPartitioner): SpatialRDD =
      IndexHelper.partitionFeatures2(rdd, spatialPartitioner)

    /**
     * Partitions this RDD using the given partitioner type. If the desired number of partitions is not provided,
     * the output number of partitions will be roughly equal to the number of partitions in the input RDD.
     *
     * @param partitionerKlass the class of the partitioner
     * @param numPartitions    the desired number of partitions. If not set, the number of partitions of the input RDD is used.
     * @return a new RDD that is partitioned using the given partitioner class
     */
    def spatialPartition(partitionerKlass: Class[_ <: SpatialPartitioner], numPartitions: Int = rdd.getNumPartitions,
                         opts: STOptions = new STOptions()): SpatialRDD = {
      val partitioner = IndexHelper.createPartitioner(rdd, partitionerKlass,
        NumPartitions(IndexHelper.Fixed, numPartitions),
        _ => 1,
        opts
      )
      IndexHelper.partitionFeatures2(rdd, partitioner)
    }

    /**
     * Establish local on each partition
     *
     * @param indexType the type of index to build
     * @return an RDD of SpatialIndex
     */
    def buildLocalIndex(indexType: IndexType): RDD[SpatialIndex] = {
      rdd.mapPartitions(iter => {
        val spatialIndex: SpatialIndex = indexType match {
          case IndexType.STRTREE => new STRtree()
          case IndexType.QUADTREE => new Quadtree()
        }
        while (iter != null && iter.hasNext) {
          val feature = iter.next()
          spatialIndex.insert(feature.getGeometry.getEnvelopeInternal, feature)
        }
        Iterator(spatialIndex)}
      , preservesPartitioning = true)
    }
  }

}
