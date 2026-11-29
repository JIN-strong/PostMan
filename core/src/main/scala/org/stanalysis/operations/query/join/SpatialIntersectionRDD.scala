
package org.stanalysis.operations.query.join

import org.stanalysis.core.partitioner.SpatialPartitioner
import org.stanalysis.core.spatialType.{EnvelopeNDLite, IFeature}
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.apache.spark.rdd.RDD
import org.apache.spark.{Dependency, NarrowDependency, Partition, TaskContext}

import scala.reflect.ClassTag

class IntersectingPartition(
                             override val index: Int,
                             @transient private val rdd1: RDD[_],
                             @transient private val rdd2: RDD[_],
                             s1Index: Int,
                             s2Index: Int,
                             val intersectionMBR: EnvelopeNDLite
                           ) extends Partition {
  val s1: Partition = rdd1.partitions(s1Index)
  val s2: Partition = rdd2.partitions(s2Index)

  override def toString: String = s"IntersectingPartition($s1, $s2)"
}

/** Each parent independently owns its feature at a shared edge. */
private[stanalysis] class PartitionOverlap(val left: EnvelopeNDLite, val right: EnvelopeNDLite)
  extends EnvelopeNDLite(left.intersectionEnvelope(right))

/**
 * An RDD that combines underlying RDDs based on their spatial location. Both underlying RDDs should be spatially
 * partitioned. It combines every pair of intersecting partitions.
 */
abstract class SpatialIntersectionRDD[T1: ClassTag, T2: ClassTag](var rdd1: RDD[T1], var rdd2: RDD[T2], includeBoundary: Boolean,
                                                                 suppliedMBRs: Seq[IndexedSeq[EnvelopeNDLite]])
  extends RDD[(EnvelopeNDLite, (Iterator[IFeature], Iterator[IFeature]))](
    rdd1.sparkContext, Nil) {

  def this(rdd1: RDD[T1], rdd2: RDD[T2], includeBoundary: Boolean) = this(rdd1, rdd2, includeBoundary, Nil)
  def this(rdd1: RDD[T1], rdd2: RDD[T2]) = this(rdd1, rdd2, false)

  val numPartitionsInRdd2: Int = rdd2.partitions.length

  // Ensure that both parent RDDs are spatially partitioned
  Seq(rdd1, rdd2).foreach(parentRDD => {
    require(parentRDD.partitioner.isDefined && parentRDD.partitioner.get.isInstanceOf[SpatialPartitioner],
      s"${this.getClass.getSimpleName} input RDDs should be spatially partitioned")
  })

  // Run a spatial join between partitions to find all pairs of overlapping partitions
  @transient val partitionMBRs: Seq[IndexedSeq[EnvelopeNDLite]] = if (suppliedMBRs.nonEmpty) suppliedMBRs else Seq(rdd1, rdd2).map{rdd => {
    val partitioner: SpatialPartitioner = rdd.partitioner.get.asInstanceOf[SpatialPartitioner]
    0.until(rdd.getNumPartitions).map(i => partitioner.getPartitionMBR(i))
  }}

  @transient var intersectPartitions: Array[Partition] = {
    val builder = Array.newBuilder[Partition]
    var index = 0
    SpatialJoinHelper.matchRectangles(partitionMBRs(0), partitionMBRs(1), includeBoundary, (i, j) => {
      val a = partitionMBRs(0)(i)
      val b = partitionMBRs(1)(j)
      val overlap = if (includeBoundary) new PartitionOverlap(a, b) else a.intersectionEnvelope(b)
      builder += new IntersectingPartition(index, rdd1, rdd2, i, j, overlap)
      index += 1
    })
    builder.result()
  }

  override protected def getPartitions: Array[Partition] = intersectPartitions

  override def getDependencies: Seq[Dependency[_]] = List(
    new NarrowDependency(rdd1) {
      def getParents(id: Int): Seq[Int] = List(intersectPartitions(id).asInstanceOf[IntersectingPartition].s1.index)
    },
    new NarrowDependency(rdd2) {
      def getParents(id: Int): Seq[Int] = List(intersectPartitions(id).asInstanceOf[IntersectingPartition].s2.index)
    }
  )

  override protected def clearDependencies(): Unit = {
    super.clearDependencies()
    rdd1 = null
    rdd2 = null
  }

  override def getPreferredLocations(split: Partition): Seq[String] = {
    val currSplit = split.asInstanceOf[IntersectingPartition]
    (rdd1.preferredLocations(currSplit.s1) ++ rdd2.preferredLocations(currSplit.s2)).distinct
  }
}

/**
 * A spatial intersection RDD that works with data loaded from files
 * @param _rdd1 first RDD
 * @param _rdd2 second RDD
 */
class SpatialIntersectionRDD1(@transient val _rdd1: SpatialRDD, @transient val _rdd2: SpatialRDD, includeBoundary: Boolean,
                              suppliedMBRs: Seq[IndexedSeq[EnvelopeNDLite]]) extends
  SpatialIntersectionRDD(_rdd1, _rdd2, includeBoundary, suppliedMBRs) {

  def this(_rdd1: SpatialRDD, _rdd2: SpatialRDD, includeBoundary: Boolean) = this(_rdd1, _rdd2, includeBoundary, Nil)

  def this(_rdd1: SpatialRDD, _rdd2: SpatialRDD) = this(_rdd1, _rdd2, false)

  override def compute(split: Partition, context: TaskContext): Iterator[(EnvelopeNDLite, (Iterator[IFeature], Iterator[IFeature]))] = {
    val partition = split.asInstanceOf[IntersectingPartition]
    val iterator1: Iterator[IFeature] = rdd1.iterator(partition.s1, context)
    val iterator2: Iterator[IFeature] = rdd2.iterator(partition.s2, context)
    val intersectionMBR = partition.intersectionMBR
    Seq((intersectionMBR, (iterator1, iterator2))).iterator
  }
}


