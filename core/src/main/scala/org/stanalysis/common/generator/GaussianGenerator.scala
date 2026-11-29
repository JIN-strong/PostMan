
package org.stanalysis.common.generator

import org.stanalysis.core.spatialType.PointND
import org.stanalysis.core.spatialType.PointND

/**
 * Generates points or boxes that are uniformly distributed in the input space
 *
 * @param partition
 */
class GaussianGenerator(partition: RandomSpatialPartition)
  extends PointBasedGenerator(partition) {

  def generatePoint: PointND = {
    val point = new PointND(geometryFactory, partition.dimensions)
    for (d <- 0 until partition.dimensions)
      point.setCoordinate(d, normal(0.5, 0.1))
    point
  }
}
