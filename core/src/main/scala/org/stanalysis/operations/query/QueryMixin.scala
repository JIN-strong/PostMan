package org.stanalysis.operations.query

import org.stanalysis.cli.SpatialJoin
import org.stanalysis.common.STFunction
import org.stanalysis.common.geoFunc.Circle
import org.stanalysis.common.util.STOptions
import org.stanalysis.core.operations.MaxItemMaxDistance
import org.stanalysis.core.operations.SpatialJoinAlgorithms.{ESJDistributedAlgorithm, ESJPredicate}
import org.stanalysis.core.partitioner.SpatialPartitioner
import org.stanalysis.core.spatialType.IFeature
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.stanalysis.core.utils.{Reprojector, SpatialPartition}
import org.apache.spark.rdd.{PartitionPruningRDD, RDD}
import org.apache.spark.sql.Row
import org.apache.spark.sql.types.StructType
import org.apache.spark.util.LongAccumulator
import org.locationtech.jts.geom.{Envelope, Geometry, Point}
import org.locationtech.jts.index.SpatialIndex

private[stanalysis] final case class DistanceJoinRecordId(partition: Int, index: Long)

private[stanalysis] final case class DistanceJoinFeature(
    original: IFeature,
    coarseGeometry: Geometry,
    recordId: DistanceJoinRecordId) extends IFeature {
  override def schema: StructType = original.schema
  override def length: Int = original.length
  override def get(i: Int): Any = original.get(i)
  override def getGeometry: Geometry = coarseGeometry
  override def copy(): Row = this
}

trait QueryMixin {
  implicit class QueryMixinFunctions(rdd: SpatialRDD) {
    /**
     * Performs a range query
     *
     * @param range the spatial range to search for
     * @return
     */
    def rangeQuery(range: Geometry, mbrCount: LongAccumulator = null): SpatialRDD = {
      val convertedRange = Reprojector.reprojectGeometry(range, rdd.first().getGeometry.getSRID)
      val workableRDD: SpatialRDD =
        if (rdd.partitioner.isDefined && rdd.partitioner.get.isInstanceOf[SpatialPartitioner]) {
          val spatialPartitioner: SpatialPartitioner = rdd.partitioner.get.asInstanceOf[SpatialPartitioner]
          val insert = spatialPartitioner.insertedPartitionID(convertedRange.getEnvelopeInternal)
          new PartitionPruningRDD(rdd, insert.contains(_))
        } else {
          rdd
        }
      (if (mbrCount == null) workableRDD else workableRDD.map(f => {
        mbrCount.add(1)
        f
      })).filter(f => {
        val t = convertedRange.intersects(f.getGeometry)
        t
      })
    }

    def KNNQuery(queryCenter1: Geometry, k: Int): SpatialRDD = {
      val queryCenter = Reprojector.reprojectGeometry(queryCenter1, rdd.first().getGeometry.getSRID)
      val partCount: Array[Long] = rdd.partitions(0) match {
        case _: SpatialPartition => rdd.partitions.map(_.asInstanceOf[SpatialPartition].numFeatures)
        case _ => Array.fill(rdd.getNumPartitions)(-1)
      }
      val tmp: SpatialRDD = if (rdd.partitioner.isDefined && rdd.partitioner.get.isInstanceOf[SpatialPartitioner] && rdd.partitions.length > 50) {
        val tree = rdd.partitioner.get.asInstanceOf[SpatialPartitioner].getGlobalIndex
        var boundary = new Envelope()
        val centerPoint: Point = queryCenter.getCentroid
        var isSumGreaterThanK = false
        for (i <- 1 until rdd.getNumPartitions if !isSumGreaterThanK) {
          var sum: Long = 0
          val parts: Array[(Int, Envelope)] = tree.nearestNeighbour(queryCenter.getEnvelopeInternal, centerPoint, new MaxItemMaxDistance, i).map(_.asInstanceOf[(Int, Envelope)])
          for (id <- parts) {
            if (partCount(id._1) == -1) {
              partCount(id._1) = new PartitionPruningRDD(rdd, _ == id._1).count()
            }
            sum += partCount(id._1)
            if (sum > k) {
              boundary = id._2
              isSumGreaterThanK = true
            }
          }
        }
        val ans: Double = Math.sqrt(Math.max(Math.pow(centerPoint.getX - boundary.getMinX, 2), Math.pow(centerPoint.getX - boundary.getMaxX, 2)
        ) + Math.max(Math.pow(centerPoint.getY - boundary.getMinY, 2), Math.pow(centerPoint.getY - boundary.getMaxY, 2)))
        val queryCirleGeometry = STFunction.envelopeToPolygon(new Circle(centerPoint, ans).computeEnvelopeInternal)
        val spatialPartitioner: SpatialPartitioner = rdd.partitioner.get.asInstanceOf[SpatialPartitioner]
        val insert = spatialPartitioner.insertedPartitionID(queryCirleGeometry.getEnvelopeInternal)
        val prunedRDD = new PartitionPruningRDD(rdd, insert.contains(_))
        prunedRDD.mapPartitions(iter => new FeatureKnnJudgement(queryCenter, k).knnJudgement(iter))
      } else {
        rdd.mapPartitions(iter => new FeatureKnnJudgement(queryCenter, k).knnJudgement(iter))
      }
      rdd.sparkContext.parallelize(tmp.takeOrdered(k)(new FeatureDistanceComparator(queryCenter, normalOrder = true)))
    }

    /**
     * Performs a spatial join between this RDD and another RDD
     *
     * @param rdd2          another RDD to be join with
     * @param joinPredicate the spatial join predicate
     * @param method        the spatial join algorithm
     * @param mbrCount      an optional counter to keep track of the number of MBR tests
     * @return a new RDD that contains pairs of matching features
     */
    def spatialJoin(rdd2: SpatialRDD, joinPredicate: ESJPredicate = ESJPredicate.Intersects,
                    method: ESJDistributedAlgorithm = null, mbrCount: LongAccumulator = null,
                    opts: STOptions = new STOptions()): RDD[(IFeature, IFeature)] = {
      SpatialJoin.spatialJoin(rdd, rdd2, joinPredicate, method, mbrCount, opts)
    }

    /**
     * Performs a fixed-radius distance join between this RDD and another RDD.
     *
     * The left geometry is expanded by the radius for the coarse spatial join. Candidate
     * pairs are refined with the original geometries and emitted without wrappers.
     */
    def distanceJoin(rdd2: SpatialRDD, distance: Double, method: ESJDistributedAlgorithm = null,
                     mbrCount: LongAccumulator = null, opts: STOptions = new STOptions()): RDD[(IFeature, IFeature)] = {
      require(distance >= 0 && !distance.isNaN && !distance.isInfinite,
        s"distance must be finite and non-negative, got $distance")

      def indexed(input: SpatialRDD, expandGeometry: Boolean): SpatialRDD =
        input.mapPartitionsWithIndex { (partition, rows) =>
          var index = 0L
          rows.flatMap { original =>
            val recordId = DistanceJoinRecordId(partition, index)
            index += 1
            val geometry = original.getGeometry
            if (geometry == null || geometry.isEmpty) {
              Iterator.empty
            } else {
              val coarseGeometry =
                if (!expandGeometry || distance == 0.0) geometry
                else {
                  val envelope = new Envelope(geometry.getEnvelopeInternal)
                  envelope.expandBy(distance)
                  geometry.getFactory.toGeometry(envelope)
                }
              Iterator(new DistanceJoinFeature(original, coarseGeometry, recordId))
            }
          }
        }

      val left = indexed(rdd, expandGeometry = true)
      val right = indexed(rdd2, expandGeometry = false)
      val candidates = SpatialJoin.spatialJoin(left, right, ESJPredicate.Intersects,
        method, mbrCount, opts)

      candidates.flatMap {
        case (leftRecord: DistanceJoinFeature, rightRecord: DistanceJoinFeature) =>
          val leftGeometry = leftRecord.original.getGeometry
          val rightGeometry = rightRecord.original.getGeometry
          if (leftGeometry != null && !leftGeometry.isEmpty &&
              rightGeometry != null && !rightGeometry.isEmpty &&
              leftGeometry.distance(rightGeometry) <= distance) {
            Iterator(((leftRecord.recordId, rightRecord.recordId),
              (leftRecord.original, rightRecord.original)))
          } else {
            Iterator.empty
          }
        case _ => Iterator.empty
      }.reduceByKey((leftPair, _) => leftPair).values
    }
  }


  implicit class IndexedQueryMixinFunctions(rdd: RDD[SpatialIndex]) {
    def rangeQuery(range: Geometry): SpatialRDD = {
      val workableRDD: RDD[SpatialIndex] =
        if (rdd.partitioner.isDefined && rdd.partitioner.get.isInstanceOf[SpatialPartitioner]) {
          val spatialPartitioner: SpatialPartitioner = rdd.partitioner.get.asInstanceOf[SpatialPartitioner]
          val insert = spatialPartitioner.insertedPartitionID(range.getEnvelopeInternal)
          new PartitionPruningRDD(rdd, insert.contains(_))
        } else {
          rdd
        }
      val resultRDD = workableRDD.mapPartitions(iter => {
        val features = iter.flatMap {
          case spatialIndex: SpatialIndex =>
            spatialIndex.query(range.getEnvelopeInternal).toArray.map(_.asInstanceOf[IFeature])
          case _ => Iterator.empty
        }
        features
      })
      resultRDD
    }

    def KNNQuery(queryCenter: Geometry, k: Int): SpatialRDD = {
      val partialOrdering = if (rdd.partitioner.isDefined && rdd.partitioner.get.isInstanceOf[SpatialPartitioner]
        && rdd.partitions.length > 50 && rdd.partitions(0).isInstanceOf[SpatialPartition]) {
        val partCount: Array[Long] = rdd.partitions.map(_.asInstanceOf[SpatialPartition].numFeatures)
        val tree = rdd.partitioner.get.asInstanceOf[SpatialPartitioner].getGlobalIndex
        var boundary = new Envelope()
        val centerPoint: Point = queryCenter.getCentroid
        var isSumGreaterThanK = false
        for (i <- 1 until rdd.getNumPartitions if !isSumGreaterThanK) {
          var sum: Int = 0
          val parts: Array[(Int, Envelope)] = tree.nearestNeighbour(queryCenter.getEnvelopeInternal, centerPoint, new MaxItemMaxDistance, i).map(_.asInstanceOf[(Int, Envelope)])
          for (part <- parts) {
            sum += partCount(part._1).toInt
            if (sum > k) {
              boundary = part._2
              isSumGreaterThanK = true
            }
          }
        }
        val ans: Double = Math.sqrt(Math.max(Math.pow(centerPoint.getX - boundary.getMinX, 2), Math.pow(centerPoint.getX - boundary.getMaxX, 2)
        ) + Math.max(Math.pow(centerPoint.getY - boundary.getMinY, 2), Math.pow(centerPoint.getY - boundary.getMaxY, 2)))
        val queryCirleGeometry = STFunction.envelopeToPolygon(new Circle(centerPoint, ans).computeEnvelopeInternal)
        val spatialPartitioner: SpatialPartitioner = rdd.partitioner.get.asInstanceOf[SpatialPartitioner]
        val insert = spatialPartitioner.insertedPartitionID(queryCirleGeometry.getEnvelopeInternal)
        val prunedRDD = new PartitionPruningRDD(rdd, insert.contains(_))
        prunedRDD.mapPartitions(iter => new FeatureKnnJudgementUsingIndex(queryCenter, k).knnJudgement(iter))
      } else {
        rdd.mapPartitions(iter => new FeatureKnnJudgementUsingIndex(queryCenter, k).knnJudgement(iter))
      }
      rdd.sparkContext.parallelize(partialOrdering.takeOrdered(k)(new FeatureDistanceComparator(queryCenter, normalOrder = true)))
    }
  }
}


object QueryMixin extends QueryMixin
