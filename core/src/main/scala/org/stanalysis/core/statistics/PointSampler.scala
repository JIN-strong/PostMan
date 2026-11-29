
package org.stanalysis.core.statistics

import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.stanalysis.core.spatialType.EnvelopeNDLite
import org.apache.spark.rdd.RDD

import scala.util.Random

/**
 * An object class that can read point samples from GeometryRDD
 */
object PointSampler {
  class CoordinateOrdering extends Ordering[Array[Double]] {
    // No ordering is actually needed.
    def compare(x: Array[Double], y: Array[Double]) = 0
  }

  implicit object CoordinateOrderingObject extends CoordinateOrdering

  /**
   * Reads a point sample from the given spatial RDD. It returns a two dimensional array where the first index
   * is the dimension and the second index is the point. This method runs an action on the given RDD.
   * The method takes both a sample size and sample ratio and it returns whichever is smaller. In other words,
   * it tries to read the given sample ratio and if the result is bigger than the sample size, it truncates it
   * to the sample size. This ensures that the final result will fit in memory regardless of the input size.
   * @param features the input features to sample
   * @param sampleSize number of sample points to read
   * @param sampleRatio the ratio of the points to read
   * @return a two-dimensional array of sample points
   */
  def pointSample(features: SpatialRDD, sampleSize: Int, sampleRatio: Double, seed: Long = System.currentTimeMillis()): Array[Array[Double]] = {
    // Calculate the size of the sample per partition
    val sizePerPartition: Int = (sampleSize * 2.0 / features.getNumPartitions).ceil.toInt

    // Perform sampling within each partition
    val partialSample: RDD[(Int, Array[Double])] = features.sample(false, sampleRatio).mapPartitionsWithIndex((id, features) => {
      val random = new Random(seed + id)
      // Keep the smallest random positions encountered by this partition.
      val sampleRecords: scala.collection.mutable.PriorityQueue[(Int, Array[Double])] =
        new scala.collection.mutable.PriorityQueue[(Int, Array[Double])]()

      // Iterate through features in the partition
      for (feature <- features; if (feature.getGeometry != null && !feature.getGeometry.isEmpty)) {
        val position: Int = random.nextInt(Int.MaxValue)

        // Check if the point should be included in the sample
        if (sampleRecords.size < sizePerPartition || position <= sampleRecords.head._1) {
          val mbr: EnvelopeNDLite = new EnvelopeNDLite().merge(feature.getGeometry)
          val point = new Array[Double](mbr.getCoordinateDimension)

          // Calculate the center of the bounding box as the sampled point
          for (d <- 0 until mbr.getCoordinateDimension)
            point(d) = mbr.getCenter(d)

          // Add or replace the point in the sample
          if (sampleRecords.size < sizePerPartition) {
            // Add directly since we did not accumulate enough points
            sampleRecords.enqueue((position, point))
          } else if (position <= sampleRecords.head._1) {
            // This point should replace the last point to keep the sample size as desired
            sampleRecords.dequeue()
            sampleRecords.enqueue((position, point))
          }
        }
      }
      sampleRecords.iterator
    })

    // Collect and sort the partial samples, then take the desired sample size
    val finalPoints = partialSample.collect.sorted.take(sampleSize).map(_._2)

    // Convert the final points to a 2D array
    if (finalPoints.isEmpty)
      Array.empty[Array[Double]]
    else {
      val numDimensions = finalPoints.head.length
      val finalCoordinates: Array[Array[Double]] = Array.ofDim[Double](numDimensions, finalPoints.length)
      var i = 0
      for (point <- finalPoints) {
        assert(point.length == numDimensions)
        for (d <- 0 until numDimensions)
          finalCoordinates(d)(i) = point(d)
        i += 1
      }
      finalCoordinates
    }
  }

}
