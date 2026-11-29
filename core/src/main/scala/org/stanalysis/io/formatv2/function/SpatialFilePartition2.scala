
package org.stanalysis.io.formatv2.function

import org.stanalysis.core.spatialType.EnvelopeNDLite
import org.apache.spark.Partition
import org.apache.spark.sql.connector.read.InputPartition

case class SpatialFilePartition2(var index: Int, filePath: String, offset: Long, length: Long,
                                override val preferredLocations: Array[String], numFeatures: Long, numPoints: Long,
                                avgSideLength: Array[Double], mbr: EnvelopeNDLite)
  extends Partition with InputPartition {
  def end: Long = offset + length
}