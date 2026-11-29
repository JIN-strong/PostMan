
package org.stanalysis.common.generator

import org.stanalysis.core.spatialType.PointND

/**
 * Generates points or boxes using the bit distribution
 *
 * @param partition
 */
class BitGenerator(partition: RandomSpatialPartition)
  extends PointBasedGenerator(partition) {

  val probability: Double = partition.opts.getDouble(BitDistribution.Probability, 0.2)

  val digits: Int = partition.opts.getInt(BitDistribution.Digits, 10)

  def generatePoint: PointND = {
    val point = new PointND(geometryFactory, partition.dimensions)
    for (d <- 0 until partition.dimensions) {
      point.setCoordinate(d, generateCoordinate)
    }
    point
  }

  private def generateCoordinate: Double = {
    var n: Double = 0.0
    for (i <- 1 to digits) {
      val c = bernoulli(probability)
      n = n + c.toDouble / (1 << i)
    }
    n
  }
}

