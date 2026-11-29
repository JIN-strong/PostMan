package org.apache.spark.sql.udt

import org.apache.spark.sql.udt.index.IndexDataType
import org.apache.spark.sql.types.UDTRegistration
import org.locationtech.jts.geom.{Envelope, Geometry}
import org.locationtech.jts.index.SpatialIndex

object UdtRegistrator {

  def registerAll(): Unit = {
    if (!UDTRegistration.exists(classOf[Geometry].getName))
    UDTRegistration.register(classOf[Geometry].getName, classOf[GeometryDataType].getName)
    if (!UDTRegistration.exists(classOf[Envelope].getName))
      UDTRegistration.register(classOf[Envelope].getName, classOf[EnvelopeDataType].getName)
    if (!UDTRegistration.exists(classOf[SpatialIndex].getName))
    UDTRegistration.register(classOf[SpatialIndex].getName, classOf[IndexDataType].getName)
  }

}
