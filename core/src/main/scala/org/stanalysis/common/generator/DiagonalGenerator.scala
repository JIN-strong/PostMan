
package org.stanalysis.common.generator

import org.stanalysis.core.spatialType.PointND

/**
 * Generates points or boxes that are uniformly distributed in the input space
 *
 * @param partition
 */
class DiagonalGenerator(partition: RandomSpatialPartition)
  extends PointBasedGenerator(partition) {

  val percentage: Double = partition.opts.getDouble(DiagonalDistribution.Percentage, 0.5)

  val buffer: Double = partition.opts.getDouble(DiagonalDistribution.Buffer, 0.2)

  val sqrt2: Double = Math.sqrt(2)

  def generatePoint: PointND = {
    val point = new PointND(geometryFactory, partition.dimensions)
    if (bernoulli(percentage) == 1) {
      val position: Double = uniform(0, 1)
      for (d <- 0 until partition.dimensions)
        point.setCoordinate(d, position)
    } else {
      val c = uniform(0, 1)
      val d = normal(0, buffer / 5)
      point.setCoordinate(0, c + d / sqrt2)
      point.setCoordinate(1, c - d / sqrt2)
    }
    point
  }
}
