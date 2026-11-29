package org.stanalysis.io.formatv2

import org.stanalysis.io.formatv1.rtree.{RTreeFeatureReader, RTreeFeatureWriter}
import org.stanalysis.io.formatv2.function.SpatialFileSourceSink

class RTreeSource extends SpatialFileSourceSink[RTreeFeatureReader, RTreeFeatureWriter] {

  /**A short name to use by users to access this source */
  override def shortName(): String = "rtree"

}
