
package org.stanalysis.io.formatv2.function

import org.stanalysis.common.enums.SpatialPredicate
import org.locationtech.jts.geom.Envelope

/**
 * A trait added to [[Scan]] to mark that it supports spatial filter pushdown
 */
trait SupportsSpatialFilterPushDown {
  def pushDownSpatialFilter(envelope: Envelope, predicateType: SpatialPredicate): Unit
}
